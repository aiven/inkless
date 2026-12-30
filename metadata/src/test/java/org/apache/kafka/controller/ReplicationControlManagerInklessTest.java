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

import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.common.DirectoryId;
import org.apache.kafka.common.ElectionType;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.StaleBrokerEpochException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.message.AlterDisklessSwitchRequestData;
import org.apache.kafka.common.message.AlterDisklessSwitchResponseData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignablePartition;
import org.apache.kafka.common.message.AlterPartitionReassignmentsRequestData.ReassignableTopic;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData.ReassignablePartitionResponse;
import org.apache.kafka.common.message.AlterPartitionReassignmentsResponseData.ReassignableTopicResponse;
import org.apache.kafka.common.message.AlterPartitionRequestData.BrokerState;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsAssignment;
import org.apache.kafka.common.message.CreatePartitionsRequestData.CreatePartitionsTopic;
import org.apache.kafka.common.message.CreatePartitionsResponseData.CreatePartitionsTopicResult;
import org.apache.kafka.common.message.CreateTopicsRequestData;
import org.apache.kafka.common.message.CreateTopicsRequestData.CreatableTopic;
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
import org.apache.kafka.common.message.SetClassicPrefixInRemoteStorageRequestData;
import org.apache.kafka.common.message.SetClassicPrefixInRemoteStorageResponseData;
import org.apache.kafka.common.metadata.ConfigRecord;
import org.apache.kafka.common.metadata.PartitionChangeRecord;
import org.apache.kafka.common.metadata.TopicRecord;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.protocol.Errors;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.requests.ApiError;
import org.apache.kafka.controller.ReplicationControlManagerTest.ReplicationControlTestContext;
import org.apache.kafka.metadata.InitDisklessLogFields;
import org.apache.kafka.metadata.LeaderRecoveryState;
import org.apache.kafka.metadata.PartitionRegistration;
import org.apache.kafka.metadata.Replicas;
import org.apache.kafka.raft.KafkaRaftClient;
import org.apache.kafka.server.common.ApiMessageAndVersion;
import org.apache.kafka.server.common.MetadataVersion;
import org.apache.kafka.server.common.TopicIdPartition;
import org.apache.kafka.server.config.ServerConfigs;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

import static org.apache.kafka.common.config.TopicConfig.DISKLESS_ENABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG;
import static org.apache.kafka.common.config.TopicConfig.SEGMENT_BYTES_CONFIG;
import static org.apache.kafka.common.protocol.Errors.FENCED_LEADER_EPOCH;
import static org.apache.kafka.common.protocol.Errors.INVALID_REPLICATION_FACTOR;
import static org.apache.kafka.common.protocol.Errors.INVALID_REPLICA_ASSIGNMENT;
import static org.apache.kafka.common.protocol.Errors.INVALID_REQUEST;
import static org.apache.kafka.common.protocol.Errors.NONE;
import static org.apache.kafka.common.protocol.Errors.NOT_CONTROLLER;
import static org.apache.kafka.common.protocol.Errors.RECORD_LIST_TOO_LARGE;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_TOPIC_ID;
import static org.apache.kafka.common.protocol.Errors.UNKNOWN_TOPIC_OR_PARTITION;
import static org.apache.kafka.controller.ControllerRequestContextUtil.anonymousContextFor;
import static org.apache.kafka.controller.ReplicationControlManagerTest.NONE_REASSIGNING;
import static org.apache.kafka.controller.ReplicationControlManagerTest.defaultBrokerEpoch;
import static org.apache.kafka.controller.ReplicationControlManagerTest.withoutConfigs;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(40)
public class ReplicationControlManagerInklessTest {
    @Nested
    // Tests Diskless single/unmanaged replica approach where a single replica is registered on KRaft but it's effectively ignored.
    class DisklessUnmanagedReplicaTests {
        @ParameterizedTest
        @CsvSource({
            "false,false",
            "false,",
            "true,false",
        })
        public void testNotCreateDisklessTopic(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless disabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }

            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // Given all brokers unfenced
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Collections.singleton("foo"), false);
            // Then the topic creation should succeed, regardless of the RF
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            expectedResponse.topics().add(new CreatableTopicResult()
                .setName("foo")
                .setNumPartitions(1)
                .setReplicationFactor((short) 3)
                .setErrorMessage(null)
                .setErrorCode((short) 0)
                .setTopicId(result.response().topics().find("foo").topicId()));
            final List<CreateTopicsResponseData.CreatableTopicConfigs> disklessTopicConfigs = result.response().topics().find("foo").configs().stream()
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertTrue(disklessTopicConfigs.isEmpty() || disklessTopicConfigs.stream().allMatch(c -> c.value().equals("false")));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
            final List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            // If diskless.enable is explicitly set, it's normalized to false; if omitted, no record is emitted.
            assertTrue(disklessConfigRecords.isEmpty() || disklessConfigRecords.stream().allMatch(c -> c.value().equals("false")));

            // Given the topic is registered
            ctx.replay(result.records());
            assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 0})
                    .setDirectories(new Uuid[] {
                        Uuid.fromString("TESTBROKER00001DIRAAAA"),
                        Uuid.fromString("TESTBROKER00002DIRAAAA"),
                        Uuid.fromString("TESTBROKER00000DIRAAAA")
                    })
                    .setIsr(new int[] {1, 2, 0})
                    .setLeader(1)
                    .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
                    .setLeaderEpoch(0)
                    .setPartitionEpoch(0)
                    .build(),
                replicationControl.getPartition(((TopicRecord) result.records().get(0).message()).topicId(), 0));

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result1 =
                replicationControl.createTopics(requestContext, request, Collections.singleton("foo"), false);
            CreateTopicsResponseData expectedResponse1 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse1.topics().add(new CreatableTopicResult().setName("foo")
                .setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code())
                .setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse1, result1.response());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,true",
            "true,NULL",
            "false,true",
        }, nullValues = "NULL")
        public void testCreateDisklessTopic_noRacks(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // When creating a topic without brokers available
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should fail with BROKER_NOT_AVAILABLE error
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            expectedResponse.topics().add(new CreatableTopicResult().setName("foo")
                .setErrorCode(Errors.BROKER_NOT_AVAILABLE.code())
                .setErrorMessage("No brokers available to create diskless topic."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));

            // Given brokers are registered
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result2 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of fenced brokers
            CreateTopicsResponseData expectedResponse2 = new CreateTopicsResponseData();
            expectedResponse2.topics().add(new CreatableTopicResult()
                .setName("foo")
                .setNumPartitions(1)
                .setReplicationFactor((short) 1)
                .setErrorMessage(null)
                .setErrorCode((short) 0)
                .setTopicId(result2.response().topics().find("foo").topicId()));
            CreateTopicsResponseData response = result2.response();
            assertEquals(expectedResponse2, withoutConfigs(response));

            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result3 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of the RF
            CreateTopicsResponseData expectedResponse3 = new CreateTopicsResponseData();
            expectedResponse3.topics().add(new CreatableTopicResult()
                .setName("foo")
                .setNumPartitions(1)
                .setReplicationFactor((short) 1)
                .setErrorMessage(null)
                .setErrorCode((short) 0)
                .setTopicId(result3.response().topics().find("foo").topicId()));
            assertEquals(expectedResponse3, withoutConfigs(result3.response()));
            final List<ConfigRecord> disklessConfigRecords = result3.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertEquals(1, disklessConfigRecords.size());
            // Then diskless is always enabled
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("true")));

            // Given the topic is registered
            ctx.replay(result3.records());
            assertEquals(
                new PartitionRegistration.Builder().setReplicas(new int[] {0})
                    .setDirectories(new Uuid[] {
                        Uuid.fromString("TESTBROKER00000DIRAAAA"),
                    })
                    .setIsr(new int[] {0})
                    .setLeader(0)
                    .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
                    .setLeaderEpoch(0)
                    .setPartitionEpoch(0)
                    .build(),
                replicationControl.getPartition(((TopicRecord) result3.records().get(0).message()).topicId(), 0));

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result4 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            CreateTopicsResponseData expectedResponse4 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse4.topics().add(new CreatableTopicResult().setName("foo")
                .setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code())
                .setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse4, result4.response());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,true",
            "true,NULL",
            "false,true",
        }, nullValues = "NULL")
        public void testCreateDisklessTopic_withRacks(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // When creating a topic without brokers available
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should fail with BROKER_NOT_AVAILABLE error
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            expectedResponse.topics().add(new CreatableTopicResult().setName("foo")
                .setErrorCode(Errors.BROKER_NOT_AVAILABLE.code())
                .setErrorMessage("No brokers available to create diskless topic."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));

            // Given brokers are registered
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result2 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of fenced brokers
            CreateTopicsResponseData expectedResponse2 = new CreateTopicsResponseData();
            expectedResponse2.topics().add(new CreatableTopicResult()
                .setName("foo")
                .setNumPartitions(1)
                .setReplicationFactor((short) 1)
                .setErrorMessage(null)
                .setErrorCode((short) 0)
                .setTopicId(result2.response().topics().find("foo").topicId()));
            CreateTopicsResponseData response = result2.response();
            assertEquals(expectedResponse2, withoutConfigs(response));

            // Given all brokers unfenced
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result3 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of the RF
            CreateTopicsResponseData expectedResponse3 = new CreateTopicsResponseData();
            expectedResponse3.topics().add(new CreatableTopicResult()
                .setName("foo")
                .setNumPartitions(1)
                .setReplicationFactor((short) 1)
                .setErrorMessage(null)
                .setErrorCode((short) 0)
                .setTopicId(result3.response().topics().find("foo").topicId()));
            assertEquals(expectedResponse3, withoutConfigs(result3.response()));
            final List<ConfigRecord> disklessConfigRecords = result3.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertEquals(1, disklessConfigRecords.size());
            // Then diskless is always enabled
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("true")));

            // Given the topic is registered
            ctx.replay(result3.records());
            assertEquals(
                new PartitionRegistration.Builder().setReplicas(new int[] {0})
                    .setDirectories(new Uuid[] {
                        Uuid.fromString("TESTBROKER00000DIRAAAA"),
                    })
                    .setIsr(new int[] {0})
                    .setLeader(0)
                    .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
                    .setLeaderEpoch(0)
                    .setPartitionEpoch(0)
                    .build(),
                replicationControl.getPartition(((TopicRecord) result3.records().get(0).message()).topicId(), 0));

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result4 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            CreateTopicsResponseData expectedResponse4 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse4.topics().add(new CreatableTopicResult().setName("foo")
                .setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code())
                .setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse4, result4.response());
        }

        @ParameterizedTest
        @CsvSource({
            "1, -2, INVALID_REPLICATION_FACTOR",
            "1, 0, INVALID_REPLICATION_FACTOR",
            "1, 2, INVALID_REPLICATION_FACTOR",
            "-2, 1, INVALID_PARTITIONS",
            "0, 1, INVALID_PARTITIONS",
        })
        public void testCreateDisklessTopicWithInvalidInput(int numPartitions, short replicationFactor, String expectedError) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);

            CreateTopicsRequestData.CreatableTopicConfigCollection disklessConfig =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            disklessConfig.add(
                new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName("diskless.enable")
                    .setValue("true")
            );

            CreateTopicsRequestData request1 = new CreateTopicsRequestData();
            request1.topics().add(new CreatableTopic().setName("baz")
                .setNumPartitions(numPartitions).setReplicationFactor(replicationFactor)
                .setConfigs(disklessConfig));

            ControllerResult<CreateTopicsResponseData> result1 =
                replicationControl.createTopics(requestContext, request1, Set.of("baz"), false);
            assertEquals(Errors.valueOf(expectedError).code(), result1.response().topics().find("baz").errorCode());
            assertEquals(List.of(), result1.records());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,false",
            "true,NULL"
            // This case is not valid because no internal topic should be explicitly created with diskless enabled.
            // Tested in testInvalidDisklessTopicCreationForInternalTopics
            // "false,true",
        }, nullValues = "NULL")
        public void testCreateInternalTopicWithDisklessEnabled(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                // If the diskless enable config is set, it should be added to the topic configs
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            final String internalTopic = Topic.GROUP_METADATA_TOPIC_NAME;
            request.topics().add(new CreatableTopic().setName(internalTopic).
                setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(internalTopic), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(internalTopic)
                    .setNumPartitions(1)
                    .setReplicationFactor((short) 3)
                    .setErrorMessage(null).setErrorCode((short) 0)
                    .setTopicId(result.response().topics().find(internalTopic).topicId()));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
            assertTrue(result.response().topics().find(internalTopic)
                .configs()
                .stream()
                .noneMatch(c -> c.name().equals(DISKLESS_ENABLE_CONFIG)));
            final List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            // Then always diskless is explicitly disabled
            assertFalse(disklessConfigRecords.isEmpty(),
                "Expected explicit diskless.enable=false ConfigRecord for internal topic");
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("false")));
        }

        @ParameterizedTest
        @ValueSource(strings = {"__remote_log_metadata", "__cluster_metadata"})
        public void testCreateSystemTopicAsClassicWhenDisklessEnabled(String systemTopic) {
            // Given a setup with diskless enabled at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a system topic creation request without explicit diskless config
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(
                new CreatableTopic()
                    .setName(systemTopic)
                    .setNumPartitions(1)
                    .setReplicationFactor((short) 3));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating the system topic
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(systemTopic), false);
            // Then the topic creation should succeed
            assertEquals(Errors.NONE.code(), result.response().topics().find(systemTopic).errorCode());
            // And diskless should not be enabled
            List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertFalse(disklessConfigRecords.isEmpty(),
                "Expected explicit diskless.enable=false ConfigRecord for system topic");
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("false")));
        }

        @ParameterizedTest
        @ValueSource(strings = {"__remote_log_metadata", "__cluster_metadata"})
        public void testRejectExplicitDisklessEnableForSystemTopics(String systemTopic) {
            // Given a setup with the diskless storage system enabled
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a system topic creation request with diskless explicitly enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(
                new CreatableTopic()
                    .setName(systemTopic)
                    .setNumPartitions(1)
                    .setReplicationFactor((short) 3)
                    .setConfigs(topicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating the system topic with diskless explicitly enabled
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(systemTopic), false);
            // Then the topic creation should be rejected
            CreatableTopicResult topicResult = result.response().topics().find(systemTopic);
            assertEquals(Errors.INVALID_REQUEST.code(), topicResult.errorCode());
            assertEquals("System topics cannot be diskless topics.", topicResult.errorMessage());
        }

        @ParameterizedTest
        @ValueSource(strings = {"__remote_log_metadata", "__cluster_metadata"})
        public void testRejectAlterConfigDisklessEnableForSystemTopics(String systemTopic) {
            // Given a setup with the diskless storage system enabled and allow-from-classic enabled
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            // Given a system topic already exists
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic(systemTopic, new int[][] {new int[] {0, 1, 2}});
            // When attempting to alter diskless.enable to true on the system topic
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, systemTopic);
            ControllerResult<Map<ConfigResource, ApiError>> result =
                ctx.configurationControl.incrementalAlterConfigs(
                    Map.of(resource, Map.of(DISKLESS_ENABLE_CONFIG,
                        new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"))),
                    false, false);
            // Then the alter config should be rejected
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().get(resource).error().code());
            assertTrue(result.response().get(resource).message().contains("System topics cannot be diskless"));
        }

        @ParameterizedTest
        @ValueSource(strings = {"__remote_log_metadata", "__cluster_metadata"})
        public void testRejectLegacyAlterConfigDisklessEnableForSystemTopics(String systemTopic) {
            // Given a setup with the diskless storage system enabled and allow-from-classic enabled
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            // Given a system topic already exists
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic(systemTopic, new int[][] {new int[] {0, 1, 2}});
            // When attempting to set diskless.enable=true via legacy AlterConfigs
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, systemTopic);
            ControllerResult<Map<ConfigResource, ApiError>> result =
                ctx.configurationControl.legacyAlterConfigs(
                    Map.of(resource, Map.of(DISKLESS_ENABLE_CONFIG, "true")),
                    false, false);
            // Then the alter config should be rejected
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().get(resource).error().code());
            assertTrue(result.response().get(resource).message().contains("System topics cannot be diskless"));
        }

        @Test
        public void testInvalidDisklessTopicCreationForInternalTopics() {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            final String internalTopic = Topic.GROUP_METADATA_TOPIC_NAME;
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic().setName(internalTopic).setConfigs(topicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(internalTopic), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(internalTopic)
                    .setErrorCode(Errors.INVALID_REQUEST.code())
                    .setErrorMessage("System topics cannot be diskless topics."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
        }

        @ParameterizedTest
        @CsvSource(value = {
            "false,true",
            "true,NULL"
        }, nullValues = "NULL")
        public void testInvalidDisklessTopicCreationWithoutSystemEnabled(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(false)
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                // If the diskless enable config is set, it should be added to the topic configs
                topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            final String topicName = "foo";
            request.topics().add(new CreatableTopic().setName(topicName).setConfigs(topicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(topicName), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(topicName)
                    .setErrorCode(Errors.INVALID_REQUEST.code())
                    .setErrorMessage("Cannot create diskless topics when the diskless storage system is disabled. Please enable the diskless storage system to create diskless topics."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
        }

        @Test
        public void testCreateTopicWithDisklessExplicitlyDisabledWhenSystemDisabledCreatesTieredTopic() {
            // Given diskless storage system is globally disabled
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(false)
                .setDefaultDisklessEnable(false)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;

            // Given a topic creation request with diskless.enable=false explicitly
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("false"));
            request.topics().add(new CreatableTopic().setName("foo")
                .setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(topicConfigs));

            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // When creating the topic
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Collections.singleton("foo"), false);

            // Then the topic creation should succeed by enabling tiered storage instead of diskless
            CreatableTopicResult topicResult = result.response().topics().find("foo");
            assertNotNull(topicResult);
            assertEquals(NONE.code(), topicResult.errorCode(),
                "Topic creation should succeed as a tiered topic when diskless is explicitly disabled and system is disabled");

            // And it should be created as a tiered topic (remote.storage.enable=true)
            List<ConfigRecord> remoteStorageConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG))
                .toList();
            assertFalse(remoteStorageConfigRecords.isEmpty(),
                "Expected remote.storage.enable config record for tiered topic");
            assertTrue(remoteStorageConfigRecords.stream().allMatch(c -> c.value().equals("true")),
                "Expected remote.storage.enable=true for tiered topic");

            // And diskless.enable should not be persisted (it was stripped)
            List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertTrue(disklessConfigRecords.isEmpty(),
                    "Expected no diskless.enable config record when diskless system is disabled");
        }

        @Test
        public void testReassignDisklessPartitions() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                topic,
                1,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );

            // No change in the replication factor.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult1 =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData().
                    setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0).setErrorMessage(null))))),
                alterResult1.response());

            ctx.replay(alterResult1.records());

            // For diskless topics, reassignment completes immediately.
            // There should be no ongoing reassignment.
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic).
                    setPartitionIndexes(List.of(0))), Long.MAX_VALUE));

            // Verify the partition now has the new replica (reassignment completed immediately)
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(1), Replicas.toList(partition.replicas));
            // ISR must match replicas — diskless brokers are immediately in-sync via object storage
            assertEquals(List.of(1), Replicas.toList(partition.isr));

            // Try to increase the replication factor (should fail for diskless).
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult2 =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorCode(INVALID_REPLICATION_FACTOR.code())
                                .setErrorMessage("The replication factor is changed from 1 to 2"))))),
                alterResult2.response());
        }

        @Test
        public void testReassignDisklessPartitionsToAllFencedBrokersIsRejected() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            String topic = "foo";
            ctx.createTestTopic(
                topic, 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            // Fence broker 1
            ctx.fenceBrokers(1);

            // Reassign to only the fenced broker — should be rejected
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorCode(INVALID_REPLICA_ASSIGNMENT.code())
                                .setErrorMessage("None of the target replicas [1] are active."))))),
                alterResult.response());
        }

        @Test
        public void testNoLeaderElectionOnBrokerFenced_noRacks() {
            // As there are no replicas to elect from, the leader should go offline but no new leader should be elected.
            // Unmanaged diskless topics register a single replica as the leader, but it's not maintained.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Get the actual leader before fencing
            PartitionRegistration partitionBefore = replication.getPartition(topicId, 0);
            int leader = partitionBefore.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerFenced(leader, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader fencing");
            assertArrayEquals(new int[]{leader}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after fencing");
        }

        @Test
        public void testNoLeaderElectionOnBrokerFenced_withRacks() {
            // As there are no replicas to elect from, the leader should go offline but no new leader should be elected.
            // Unmanaged diskless topics register a single replica as the leader, but it's not maintained.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Get the actual leader before fencing
            PartitionRegistration partitionBefore = replication.getPartition(topicId, 0);
            int leader = partitionBefore.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerFenced(leader, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader fencing");
            assertArrayEquals(new int[]{leader}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after fencing");
        }

        @Test
        public void testNoReplicaChangeOnShutdown_noRacks() {
            // As there are no replicas to elect from, the leader should go offline but no new leader should be elected.
            // Unmanaged diskless topics register a single replica as the leader, but it's not maintained.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Get the actual leader before shutdown
            PartitionRegistration partitionBefore = replication.getPartition(topicId, 0);
            int leader = partitionBefore.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerShutdown(leader, true, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader shutdown");
            assertArrayEquals(new int[]{leader}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after shutdown");
        }

        @Test
        public void testNoReplicaChangeOnShutdown_withRacks() {
            // As there are no replicas to elect from, the leader should go offline but no new leader should be elected.
            // Unmanaged diskless topics register a single replica as the leader, but it's not maintained.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Get the actual leader before shutdown
            PartitionRegistration partitionBefore = replication.getPartition(topicId, 0);
            int leader = partitionBefore.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerShutdown(leader, true, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader shutdown");
            assertArrayEquals(new int[]{leader}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after shutdown");
        }

        @Test
        void testDisklessMarksLeaderOfflineOnUnregister_noRacks() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final int numPartitions = 6;
            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                numPartitions,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Identify partitions that have broker 0 as leader before unregistering
            Set<Integer> partitionsWithBroker0AsLeader = new HashSet<>();
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                if (partition.leader == 0) {
                    partitionsWithBroker0AsLeader.add(partitionId);
                }
            }

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerUnregistered(0, 100, records);
            ctx.replay(records);

            // All partitions should remain present and keep the original replica/ISR,
            // only leaders on broker 0 should be marked offline.
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                assertNotNull(partition, "Partition " + partitionId + " should exist after broker unregistration");
                assertEquals(1, partition.replicas.length, "Replicas should have 1 element for partition " + partitionId);
                assertEquals(1, partition.isr.length, "ISR should have 1 element for partition " + partitionId);
                if (partitionsWithBroker0AsLeader.contains(partitionId)) {
                    assertEquals(-1, partition.leader, "Leader should be offline for partition " + partitionId + " (was on broker 0)");
                } else {
                    assertTrue(partition.leader >= 0, "Leader should remain online for partition " + partitionId + " (was not on broker 0)");
                }
            }
        }

        @Test
        void testDisklessMarksLeaderOfflineOnUnregister_withRacks() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            final int numPartitions = 6;
            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                numPartitions,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Identify partitions that have broker 0 as leader before unregistering
            Set<Integer> partitionsWithBroker0AsLeader = new HashSet<>();
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                if (partition.leader == 0) {
                    partitionsWithBroker0AsLeader.add(partitionId);
                }
            }

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerUnregistered(0, 100, records);
            ctx.replay(records);

            // All partitions should remain present and keep the original replica/ISR,
            // only leaders on broker 0 should be marked offline.
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                assertNotNull(partition, "Partition " + partitionId + " should exist after broker unregistration");
                assertEquals(1, partition.replicas.length, "Replicas should have 1 element for partition " + partitionId);
                assertEquals(1, partition.isr.length, "ISR should have 1 element for partition " + partitionId);
                if (partitionsWithBroker0AsLeader.contains(partitionId)) {
                    assertEquals(-1, partition.leader, "Leader should be offline for partition " + partitionId + " (was on broker 0)");
                } else {
                    assertTrue(partition.leader >= 0, "Leader should remain online for partition " + partitionId + " (was not on broker 0)");
                }
            }
        }

        @Test
        void testManualReplicaAssignmentsShouldBeRejected() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Expectation: providing manual replica assignments for a diskless topic should be rejected.
            ctx.createTestTopic(
                "foo",
                new int[][] {new int[] {0, 1}, new int[] {1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                INVALID_REQUEST.code()
            );
        }

        @Test
        public void testAddPartitionsAutoPlacement() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            // Create a diskless topic with RF=1 (unmanaged), 1 partition
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                topic, 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            // Add 2 more partitions (auto-placement, no manual assignments)
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(3).setAssignments(null)));
            assertEquals(NONE.code(), addResult.response().get(0).errorCode());
            ctx.replay(addResult.records());

            // Verify new partitions have RF=1 (inherited from existing partition)
            for (int p = 0; p < 3; p++) {
                PartitionRegistration partition = replication.getPartition(createResult.topicId(), p);
                assertNotNull(partition, "Partition " + p + " should exist");
                assertEquals(1, partition.replicas.length,
                    "Partition " + p + " should have RF=1");
                assertTrue(partition.leader >= 0,
                    "Partition " + p + " should have a valid leader");
            }
        }

        @Test
        public void testAddPartitionsWithFencedBroker() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=1 (unmanaged), 1 partition
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                topic, 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            // Fence broker 2
            ctx.fenceBrokers(2);

            // Add 2 more partitions — should succeed, new partitions placed on unfenced brokers
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(3).setAssignments(null)));
            assertEquals(NONE.code(), addResult.response().get(0).errorCode());
            ctx.replay(addResult.records());

            // Verify new partitions are placed on unfenced brokers
            for (int p = 1; p < 3; p++) {
                PartitionRegistration partition = replication.getPartition(createResult.topicId(), p);
                assertNotNull(partition, "Partition " + p + " should exist");
                assertEquals(1, partition.replicas.length,
                    "Partition " + p + " should have RF=1");
                assertNotEquals(2, partition.replicas[0],
                    "Partition " + p + " should not be placed on fenced broker");
                assertTrue(partition.leader >= 0,
                    "Partition " + p + " should have a valid leader");
            }
        }

        @Test
        public void testAddPartitionsManualAssignmentRejectedForUnmanaged() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            // Create a diskless topic with RF=1 (unmanaged), 1 partition
            String topic = "foo";
            ctx.createTestTopic(topic, 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            // Try to add 1 partition with manual assignment — should be rejected
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(2).setAssignments(List.of(
                        new CreatePartitionsAssignment().setBrokerIds(List.of(1))))));
            assertEquals(INVALID_REPLICA_ASSIGNMENT.code(), addResult.response().get(0).errorCode());
            assertEquals("A manual partition assignment cannot be specified for diskless topics.",
                addResult.response().get(0).errorMessage());
        }
    }

    @Nested
    // Tests Diskless managed-replicas
    class DisklessManagedReplicasTests {
        @ParameterizedTest
        @CsvSource(value = {
            "false,false",
            "false,NULL",
            "true,false",
        }, nullValues = "NULL")
        public void testCreatesClassicTopicWhenDisklessDisabled(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless disabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }

            request.topics().add(new CreatableTopic().setName("foo").
                setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // Given all brokers unfenced
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless disabled
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Collections.singleton("foo"), false);
            // Then the topic creation should succeed as a classic topic with RF=3
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            expectedResponse.topics().add(new CreatableTopicResult().setName("foo").
                setNumPartitions(1).setReplicationFactor((short) 3).
                setErrorMessage(null).setErrorCode((short) 0).
                setTopicId(result.response().topics().find("foo").topicId()));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
            final List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            if (!disklessConfigRecords.isEmpty()) {
                // Then always diskless is disabled
                assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("false")));
            }

            // Given the topic is registered
            ctx.replay(result.records());
            assertEquals(new PartitionRegistration.Builder().setReplicas(new int[] {1, 2, 0}).
                    setDirectories(new Uuid[] {
                        Uuid.fromString("TESTBROKER00001DIRAAAA"),
                        Uuid.fromString("TESTBROKER00002DIRAAAA"),
                        Uuid.fromString("TESTBROKER00000DIRAAAA")
                    }).
                    setIsr(new int[] {1, 2, 0}).setLeader(1).setLeaderRecoveryState(LeaderRecoveryState.RECOVERED).setLeaderEpoch(0).setPartitionEpoch(0).build(),
                replicationControl.getPartition(
                    ((TopicRecord) result.records().get(0).message()).topicId(), 0));

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result1 =
                replicationControl.createTopics(requestContext, request, Collections.singleton("foo"), false);
            CreateTopicsResponseData expectedResponse1 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse1.topics().add(new CreatableTopicResult().setName("foo").
                setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code()).
                setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse1, result1.response());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,true",
            "true,NULL",
            "false,true",
        }, nullValues = "NULL")
        public void testCreateDisklessTopic_noRacks(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            request.topics().add(new CreatableTopic().setName("foo").
                setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // When creating a topic without brokers available
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should fail with INVALID_REPLICATION_FACTOR
            // (standard Kafka behavior when no brokers can satisfy the requested RF)
            assertEquals(Errors.INVALID_REPLICATION_FACTOR.code(),
                result.response().topics().find("foo").errorCode());

            // Given brokers are registered
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result2 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed with RF=3 (default.replication.factor),
            // regardless of fenced brokers
            CreateTopicsResponseData expectedResponse2 = new CreateTopicsResponseData();
            expectedResponse2.topics().add(new CreatableTopicResult().setName("foo").
                setNumPartitions(1).setReplicationFactor((short) 3).
                setErrorMessage(null).setErrorCode((short) 0).
                setTopicId(result2.response().topics().find("foo").topicId()));
            CreateTopicsResponseData response = result2.response();
            assertEquals(expectedResponse2, withoutConfigs(response));

            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result3 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed with RF=3 (default.replication.factor)
            CreateTopicsResponseData expectedResponse3 = new CreateTopicsResponseData();
            expectedResponse3.topics().add(new CreatableTopicResult().setName("foo").
                setNumPartitions(1).setReplicationFactor((short) 3).
                setErrorMessage(null).setErrorCode((short) 0).
                setTopicId(result3.response().topics().find("foo").topicId()));
            assertEquals(expectedResponse3, withoutConfigs(result3.response()));
            final List<ConfigRecord> disklessConfigRecords = result3.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertEquals(1, disklessConfigRecords.size());
            // Then diskless is always enabled
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("true")));

            // Given the topic is registered
            ctx.replay(result3.records());
            PartitionRegistration partition = replicationControl.getPartition(
                ((TopicRecord) result3.records().get(0).message()).topicId(), 0);
            assertEquals(3, partition.replicas.length, "RF should be 3 (default.replication.factor)");
            assertEquals(3, partition.isr.length, "All brokers are active so ISR should equal replicas");
            assertTrue(partition.leader >= 0, "Leader should be elected");

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result4 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            CreateTopicsResponseData expectedResponse4 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse4.topics().add(new CreatableTopicResult().setName("foo").
                setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code()).
                setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse4, result4.response());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,true",
            "true,NULL",
            "false,true",
        }, nullValues = "NULL")
        public void testCreateDisklessTopic_withRacks(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given a request to create a kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            request.topics().add(new CreatableTopic().setName("foo").
                setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));

            // When creating a topic without brokers available
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should fail with INVALID_REPLICATION_FACTOR
            // (standard Kafka behavior when no brokers can satisfy the requested RF)
            assertEquals(Errors.INVALID_REPLICATION_FACTOR.code(),
                result.response().topics().find("foo").errorCode());

            // Given brokers are registered
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result2 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of fenced brokers
            CreateTopicsResponseData expectedResponse2 = new CreateTopicsResponseData();
            expectedResponse2.topics().add(new CreatableTopicResult().setName("foo").
                setNumPartitions(1).setReplicationFactor((short) 3).
                setErrorMessage(null).setErrorCode((short) 0).
                setTopicId(result2.response().topics().find("foo").topicId()));
            CreateTopicsResponseData response = result2.response();
            assertEquals(expectedResponse2, withoutConfigs(response));

            // Given all brokers unfenced
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            // When creating a topic with diskless enabled
            ControllerResult<CreateTopicsResponseData> result3 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            // Then the topic creation should succeed, regardless of the RF
            CreateTopicsResponseData expectedResponse3 = new CreateTopicsResponseData();
            expectedResponse3.topics().add(new CreatableTopicResult().setName("foo").
                setNumPartitions(1).setReplicationFactor((short) 3).
                setErrorMessage(null).setErrorCode((short) 0).
                setTopicId(result3.response().topics().find("foo").topicId()));
            assertEquals(expectedResponse3, withoutConfigs(result3.response()));
            final List<ConfigRecord> disklessConfigRecords = result3.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            assertEquals(1, disklessConfigRecords.size());
            // Then diskless is always enabled
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("true")));

            // Given the topic is registered
            ctx.replay(result3.records());
            assertEquals(
                new PartitionRegistration.Builder().setReplicas(new int[] {0, 1, 2}).
                    setDirectories(new Uuid[] {
                        Uuid.fromString("TESTBROKER00000DIRAAAA"),
                        Uuid.fromString("TESTBROKER00001DIRAAAA"),
                        Uuid.fromString("TESTBROKER00002DIRAAAA"),
                    }).
                    setIsr(new int[] {0, 1, 2})
                    .setLeader(0)
                    .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
                    .setLeaderEpoch(0)
                    .setPartitionEpoch(0)
                    .build(),
                replicationControl.getPartition(((TopicRecord) result3.records().get(0).message()).topicId(), 0));

            // When creating a topic with diskless enabled and already exists
            ControllerResult<CreateTopicsResponseData> result4 =
                replicationControl.createTopics(requestContext, request, Set.of("foo"), false);
            CreateTopicsResponseData expectedResponse4 = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse4.topics().add(new CreatableTopicResult().setName("foo").
                setErrorCode(Errors.TOPIC_ALREADY_EXISTS.code()).
                setErrorMessage("Topic 'foo' already exists."));
            assertEquals(expectedResponse4, result4.response());
        }

        @ParameterizedTest
        @CsvSource({
            "1, -2, INVALID_REPLICATION_FACTOR",
            "1, 0, INVALID_REPLICATION_FACTOR",
            "-2, 1, INVALID_PARTITIONS",
            "0, 1, INVALID_PARTITIONS",
        })
        public void testCreateDisklessTopicWithInvalidInput(int numPartitions, short replicationFactor, String expectedError) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);

            CreateTopicsRequestData.CreatableTopicConfigCollection disklessConfig =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            disklessConfig.add(
                new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName("diskless.enable")
                    .setValue("true")
            );

            CreateTopicsRequestData request1 = new CreateTopicsRequestData();
            request1.topics().add(new CreatableTopic().setName("baz")
                .setNumPartitions(numPartitions).setReplicationFactor(replicationFactor)
                .setConfigs(disklessConfig));

            ControllerResult<CreateTopicsResponseData> result1 =
                replicationControl.createTopics(requestContext, request1, Set.of("baz"), false);
            assertEquals(Errors.valueOf(expectedError).code(), result1.response().topics().find("baz").errorCode());
            assertEquals(List.of(), result1.records());
        }

        @ParameterizedTest
        @CsvSource(value = {
            "true,false",
            "true,NULL"
            // This case is not valid because no internal topic should be explicitly created with diskless enabled.
            // Tested in testInvalidDisklessTopicCreationForInternalTopics
            // "false,true",
        }, nullValues = "NULL")
        public void testCreateInternalTopicWithDisklessEnabled(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection creatableTopicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                // If the diskless enable config is set, it should be added to the topic configs
                creatableTopicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            final String internalTopic = Topic.GROUP_METADATA_TOPIC_NAME;
            request.topics().add(new CreatableTopic().setName(internalTopic).
                setNumPartitions(-1).setReplicationFactor((short) -1)
                .setConfigs(creatableTopicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(internalTopic), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should succeed with diskless disabled for internal topics
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(internalTopic)
                    .setNumPartitions(1)
                    .setReplicationFactor((short) 3)
                    .setErrorMessage(null).setErrorCode((short) 0)
                    .setTopicId(result.response().topics().find(internalTopic).topicId()));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
            assertTrue(result.response().topics().find(internalTopic)
                .configs()
                .stream()
                .noneMatch(c -> c.name().equals(DISKLESS_ENABLE_CONFIG)));
            final List<ConfigRecord> disklessConfigRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(c -> c.name().equals(DISKLESS_ENABLE_CONFIG))
                .toList();
            // Then always diskless is disabled
            assertTrue(disklessConfigRecords.stream().allMatch(c -> c.value().equals("false")));
        }

        @Test
        public void testInvalidDisklessTopicCreationForInternalTopics() {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            final String internalTopic = Topic.GROUP_METADATA_TOPIC_NAME;
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic().setName(internalTopic).setConfigs(topicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(internalTopic), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(internalTopic)
                    .setErrorCode(Errors.INVALID_REQUEST.code())
                    .setErrorMessage("System topics cannot be diskless topics."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
        }

        @ParameterizedTest
        @CsvSource(value = {
            "false,true",
            "true,NULL"
        }, nullValues = "NULL")
        public void testInvalidDisklessTopicCreationWithoutSystemEnabled(boolean logDisklessEnableServerConfig, String disklessEnableTopicConfig) {
            // Given a setup with diskless defined at the server level
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(false)
                .setDefaultDisklessEnable(logDisklessEnableServerConfig)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            // Given an internal kafka topic with diskless enabled
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            CreateTopicsRequestData.CreatableTopicConfigCollection topicConfigs = new CreateTopicsRequestData.CreatableTopicConfigCollection();
            if (disklessEnableTopicConfig != null) {
                // If the diskless enable config is set, it should be added to the topic configs
                topicConfigs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                    .setName(DISKLESS_ENABLE_CONFIG)
                    .setValue(disklessEnableTopicConfig));
            }
            final String topicName = "foo";
            request.topics().add(new CreatableTopic().setName(topicName).setConfigs(topicConfigs));
            // Given all brokers unfenced
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            // When creating an internal topic with diskless enabled, disable it
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            ControllerResult<CreateTopicsResponseData> result =
                replicationControl.createTopics(requestContext, request, Set.of(topicName), false);
            CreateTopicsResponseData expectedResponse = new CreateTopicsResponseData();
            // Then the topic creation should fail with TOPIC_ALREADY_EXISTS error
            expectedResponse.topics().add(
                new CreatableTopicResult()
                    .setName(topicName)
                    .setErrorCode(Errors.INVALID_REQUEST.code())
                    .setErrorMessage("Cannot create diskless topics when the diskless storage system is disabled. Please enable the diskless storage system to create diskless topics."));
            assertEquals(expectedResponse, withoutConfigs(result.response()));
        }

        @Test
        public void testReassignDisklessPartitions() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(topic, new int[][] {new int[] {0}}, Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // No change in the replication factor.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult1 =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData().
                    setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0).setErrorMessage(null))))),
                alterResult1.response());

            ctx.replay(alterResult1.records());

            // For diskless topics, reassignment completes immediately.
            // There should be no ongoing reassignment.
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic).
                    setPartitionIndexes(List.of(0))), Long.MAX_VALUE));

            // Verify the partition now has the new replica (reassignment completed immediately)
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(1), Replicas.toList(partition.replicas));
            // ISR must match replicas — diskless brokers are immediately in-sync via object storage
            assertEquals(List.of(1), Replicas.toList(partition.isr));

            // Increase the replication factor: allowed for managed diskless topics.
            // Data lives in object storage, so the new replica set is applied immediately.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult2 =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorMessage(null))))),
                alterResult2.response());

            ctx.replay(alterResult2.records());

            // The replication factor is now 2, applied immediately (no ongoing reassignment).
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic).
                    setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
            PartitionRegistration increased = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(0, 1), Replicas.toList(increased.replicas));
            assertEquals(List.of(0, 1), Replicas.toList(increased.isr));
        }

        @Test
        public void testIncreaseReplicationFactorForManagedDisklessTopic() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // A diskless topic created with RF=1 (e.g. before managed replicas were enabled).
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                topic, new int[][] {new int[] {0}}, Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);
            assertEquals(1, replication.getPartition(createResult.topicId(), 0).replicas.length);

            // Grow the replica set from 1 to 3.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 1, 2)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorMessage(null))))),
                alterResult.response());

            ctx.replay(alterResult.records());

            // RF is now 3 and all replicas are in ISR (diskless: no catch-up needed).
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic).
                    setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(0, 1, 2), Replicas.toList(partition.replicas));
            assertEquals(List.of(0, 1, 2), Replicas.toList(partition.isr));
        }

        @Test
        public void testDecreaseReplicationFactorForManagedDisklessTopic() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                topic, new int[][] {new int[] {0, 1, 2}}, Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);
            assertEquals(3, replication.getPartition(createResult.topicId(), 0).replicas.length);

            // Shrink the replica set from 3 to 1.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorMessage(null))))),
                alterResult.response());

            ctx.replay(alterResult.records());

            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(0), Replicas.toList(partition.replicas));
            assertEquals(List.of(0), Replicas.toList(partition.isr));
        }

        @Test
        public void testReassignSwitchedPartitionStagesTargetInsteadOfGrantingIsr() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Classic topic switched to diskless with a committed seal, so records below offset 100
            // exist only in the local logs of brokers 0 and 1.
            String topic = "switched";
            Uuid topicId = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig(topic, DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            // Swap broker 1 for broker 2. Broker 2 holds none of the classic prefix.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 2)))))));
            ctx.replay(alterResult.records());

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertFalse(Replicas.contains(partition.isr, 2),
                "Broker 2 must not be granted ISR by the reassignment: it holds none of the classic "
                    + "prefix below the seal and has to earn ISR through AlterPartition");
            assertTrue(Replicas.contains(partition.addingReplicas, 2),
                "Broker 2 should be staged as an adding replica");
            assertTrue(Replicas.contains(partition.removingReplicas, 1),
                "Broker 1 should be staged as a removing replica, not dropped immediately");
            assertNotEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic)
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE),
                "The reassignment stays in progress until the new replica catches up");
            assertEquals(100L, partition.classicToDisklessStartOffset,
                "The seal should be untouched by the reassignment");

            // Once broker 2 has caught up and the leader reports it in sync, the reassignment must
            // complete -- otherwise routing switched partitions through the staged path would leave
            // them reassigning forever.
            ctx.alterPartition(new TopicIdPartition(topicId, 0), 0,
                List.of(
                    new BrokerState().setBrokerId(0).setBrokerEpoch(defaultBrokerEpoch(0)),
                    new BrokerState().setBrokerId(1).setBrokerEpoch(defaultBrokerEpoch(1)),
                    new BrokerState().setBrokerId(2).setBrokerEpoch(defaultBrokerEpoch(2))),
                LeaderRecoveryState.RECOVERED);

            PartitionRegistration completed = replication.getPartition(topicId, 0);
            assertEquals(List.of(0, 2), Replicas.toList(completed.replicas),
                "Reassignment should have completed to the target replica set");
            assertEquals(List.of(), Replicas.toList(completed.addingReplicas));
            assertEquals(List.of(), Replicas.toList(completed.removingReplicas));
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic)
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
        }

        @Test
        public void testCancelReassignmentOfSwitchedPartitionRevertsStagedState() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            String topic = "switched";
            Uuid topicId = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig(topic, DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 2)))))));
            ctx.replay(alterResult.records());
            assertTrue(Replicas.contains(replication.getPartition(topicId, 0).addingReplicas, 2),
                "precondition: the reassignment must be staged, not applied in one step");

            // Switched partitions are the first diskless partitions to carry real adding/removing
            // state, so cancellation has to unwind it through the standard revert path.
            ControllerResult<AlterPartitionReassignmentsResponseData> cancelResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(null))))));
            ctx.replay(cancelResult.records());

            PartitionRegistration reverted = replication.getPartition(topicId, 0);
            assertEquals(List.of(0, 1), Replicas.toList(reverted.replicas),
                "Cancelling should revert to the original replica set");
            assertEquals(List.of(), Replicas.toList(reverted.addingReplicas));
            assertEquals(List.of(), Replicas.toList(reverted.removingReplicas));
            assertFalse(Replicas.contains(reverted.isr, 2),
                "Broker 2 must not be left in ISR after cancellation");
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic)
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
            assertEquals(100L, reverted.classicToDisklessStartOffset,
                "The seal should be untouched by cancellation");
        }

        @Test
        public void testReassignConsolidatingSwitchedPartitionAlsoStages() {
            // Controller side only: a consolidating switched partition in phase 1 (flag unset) stages
            // like any other phase-1 partition, and finishes once the leader reports the new replica
            // in sync. The alterPartition call below stands in for that report. Until a follow-up
            // change stops consolidation in phase 1, a real follower can leave the classic fetcher
            // at the seal without reporting it, so the move can wait until the flag commit finishes it.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            String topic = "switched-consolidating";
            Uuid topicId = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig(topic, DISKLESS_ENABLE_CONFIG, "true");
            ctx.alterTopicConfig(topic, REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(0, 2)))))));
            ctx.replay(alterResult.records());

            PartitionRegistration staged = replication.getPartition(topicId, 0);
            assertFalse(Replicas.contains(staged.isr, 2),
                "Consolidation must not restore the one-step ISR grant in phase 1");
            assertTrue(Replicas.contains(staged.addingReplicas, 2));

            ctx.alterPartition(new TopicIdPartition(topicId, 0), 0,
                List.of(
                    new BrokerState().setBrokerId(0).setBrokerEpoch(defaultBrokerEpoch(0)),
                    new BrokerState().setBrokerId(1).setBrokerEpoch(defaultBrokerEpoch(1)),
                    new BrokerState().setBrokerId(2).setBrokerEpoch(defaultBrokerEpoch(2))),
                LeaderRecoveryState.RECOVERED);

            PartitionRegistration completed = replication.getPartition(topicId, 0);
            assertEquals(List.of(0, 2), Replicas.toList(completed.replicas));
            assertEquals(List.of(), Replicas.toList(completed.addingReplicas));
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic)
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
        }

        @Test
        public void testReassignSwitchedPartitionWithClassicPrefixInRemoteStorageCompletesInOneStep() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2, 3, 4, 5);
            ctx.unfenceBrokers(0, 1, 2, 3, 4, 5);

            String topic = "switched-phase2";
            Uuid topicId = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig(topic, DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord phase2Setup = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0);
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            ctx.replay(List.of(new ApiMessageAndVersion(phase2Setup, (short) 0)));

            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(3, 4, 5)))))));
            ctx.replay(alterResult.records());

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertEquals(List.of(3, 4, 5), Replicas.toList(partition.replicas));
            assertEquals(List.of(3, 4, 5), Replicas.toList(partition.isr));
            assertEquals(List.of(), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(), Replicas.toList(partition.removingReplicas));
            assertEquals(NONE_REASSIGNING, replication.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName(topic)
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
        }

        // Phase 1: move [0, 1, 2] to [1, 2, 3], then fence broker 3 and commit the flag. Broker 3 can't
        // join the ISR, so the move survives the flag commit with adding=[3] and removing=[0].
        private Uuid phase2PartitionWithUnfinishedReassignment(ReplicationControlTestContext ctx) {
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2, 3);
            ctx.unfenceBrokers(0, 1, 2, 3);
            Uuid topicId = ctx.createTestTopic("switched", new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig("switched", DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            ctx.replay(replication.alterPartitionReassignments(reassignmentRequest("switched", 1, 2, 3)).records());
            ctx.fenceBrokers(3);

            PartitionChangeRecord flagRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
            flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            ctx.replay(List.of(new ApiMessageAndVersion(flagRecord, (short) 0)));

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertTrue(partition.classicPrefixInRemoteStorage);
            assertArrayEquals(new int[] {3}, partition.addingReplicas);
            assertArrayEquals(new int[] {0}, partition.removingReplicas);
            return topicId;
        }

        private AlterPartitionReassignmentsRequestData reassignmentRequest(String topic, Integer... replicas) {
            return new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                new ReassignableTopic().setName(topic).setPartitions(List.of(
                    new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(replicas))))));
        }

        @Test
        public void testRetargetAfterFlagKeepsRequestedReplicasWhenTargetKeepsRemovingReplica() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            Uuid topicId = phase2PartitionWithUnfinishedReassignment(ctx);

            // [0, 1, 3] keeps broker 0, which the unfinished move was removing. The stale removing=[0]
            // must not silently drop it from the requested replica set.
            ctx.replay(ctx.replicationControl.alterPartitionReassignments(
                reassignmentRequest("switched", 0, 1, 3)).records());

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(0, 1, 3), Replicas.toList(partition.replicas));
            assertEquals(List.of(), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(), Replicas.toList(partition.removingReplicas));
        }

        @Test
        public void testRetargetAfterFlagClearsStaleAddingReplica() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            Uuid topicId = phase2PartitionWithUnfinishedReassignment(ctx);

            // [0, 1, 2] drops broker 3, which the unfinished move was adding. The stale adding=[3]
            // must not keep the partition reassigning forever.
            ctx.replay(ctx.replicationControl.alterPartitionReassignments(
                reassignmentRequest("switched", 0, 1, 2)).records());

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(0, 1, 2), Replicas.toList(partition.replicas));
            assertEquals(List.of(), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(), Replicas.toList(partition.removingReplicas));
            assertEquals(NONE_REASSIGNING, ctx.replicationControl.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName("switched")
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
        }

        @Test
        public void testRetargetAfterFlagToExactCurrentReplicasClearsUnfinishedReassignment() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            Uuid topicId = phase2PartitionWithUnfinishedReassignment(ctx);
            assertEquals(List.of(1, 2, 3, 0), Replicas.toList(ctx.replicationControl.getPartition(topicId, 0).replicas));

            // The replica list [1, 2, 3, 0] equals the current list, which still contains the replica
            // the unfinished move was removing. The request must clear the move, or broker 0 is dropped
            // later when broker 3 unfences, leaving three replicas instead of the four requested.
            ctx.replay(ctx.replicationControl.alterPartitionReassignments(
                reassignmentRequest("switched", 1, 2, 3, 0).setAllowReplicationFactorChange(true)).records());

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(1, 2, 3, 0), Replicas.toList(partition.replicas));
            assertEquals(List.of(), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(), Replicas.toList(partition.removingReplicas));

            ctx.unfenceBrokers(3);
            assertEquals(List.of(1, 2, 3, 0), Replicas.toList(ctx.replicationControl.getPartition(topicId, 0).replicas));
        }

        @Test
        public void testUnfenceCompletesPhase2ReassignmentAndElectsUnfencingBroker() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2, 3);
            ctx.unfenceBrokers(0, 1, 2, 3);
            Uuid topicId = ctx.createTestTopic("switched", new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig("switched", DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            // Phase 1: move [0, 1, 2] to [3], then fence broker 3 and commit the flag. Broker 3 can't
            // join the ISR, so the move survives the flag commit.
            ctx.replay(replication.alterPartitionReassignments(
                reassignmentRequest("switched", 3).setAllowReplicationFactorChange(true)).records());
            ctx.fenceBrokers(3);
            PartitionChangeRecord flagRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
            flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            ctx.replay(List.of(new ApiMessageAndVersion(flagRecord, (short) 0)));
            PartitionRegistration beforeUnfence = replication.getPartition(topicId, 0);
            assertTrue(beforeUnfence.classicPrefixInRemoteStorage);
            assertArrayEquals(new int[] {3}, beforeUnfence.addingReplicas);
            assertEquals(0, beforeUnfence.leader);

            // The controller completes the move before it replays the unfence record. Broker 3 is the
            // only target replica, so the election must accept it or the partition goes offline.
            ctx.unfenceBrokers(3);

            PartitionRegistration afterUnfence = replication.getPartition(topicId, 0);
            assertEquals(List.of(3), Replicas.toList(afterUnfence.replicas));
            assertEquals(3, afterUnfence.leader, "Unfencing broker 3 must lead: " + afterUnfence);
            assertEquals(List.of(3), Replicas.toList(afterUnfence.isr));
            assertEquals(0, afterUnfence.addingReplicas.length);
            assertEquals(0, afterUnfence.removingReplicas.length);
        }

        @Test
        public void testUnfenceElectsUnfencingBrokerForLeaderlessBornDisklessPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);
            Uuid topicId = ctx.createTestTopic("born", new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0).topicId();

            // Broker 1 is fenced and leaves the ISR. While broker 1 is still down, broker 0 is
            // fenced as the last ISR member. fenceBrokers(0, 1) keeps 1 fenced and fences only 0.
            ctx.fenceBrokers(1);
            ctx.fenceBrokers(0, 1);
            PartitionRegistration leaderless = replication.getPartition(topicId, 0);
            assertEquals(-1, leaderless.leader, "Partition should be leaderless: " + leaderless);
            assertFalse(Replicas.contains(leaderless.isr, 1), "Broker 1 should be out of the ISR: " + leaderless);

            ctx.unfenceBrokers(1);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertEquals(1, partition.leader, "Unfencing broker 1 must lead: " + partition);
            assertTrue(Replicas.contains(partition.isr, 1));
        }

        // Phase 1: move [0, 1, 2] to [1, 2, 3]. Broker 3 holds none of the classic prefix, so it is
        // staged with adding=[3] and removing=[0] until it joins the ISR.
        private Uuid phase1PartitionWithStagedReassignment(ReplicationControlTestContext ctx) {
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2, 3, 4);
            ctx.unfenceBrokers(0, 1, 2, 3, 4);
            Uuid topicId = ctx.createTestTopic("switched", new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0)
                .topicId();
            ctx.alterTopicConfig("switched", DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, topicId, 100L);

            ctx.replay(replication.alterPartitionReassignments(reassignmentRequest("switched", 1, 2, 3)).records());

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertFalse(partition.classicPrefixInRemoteStorage);
            assertEquals(List.of(3), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(0), Replicas.toList(partition.removingReplicas));
            return topicId;
        }

        @Test
        public void testRetargetStagedReassignmentDropsAddingReplicaThatIsNoLongerRequested() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            Uuid topicId = phase1PartitionWithStagedReassignment(ctx);

            // [0, 1, 2] cancels the move. Broker 3 is no longer requested, so the stale adding=[3]
            // must go: a move that waits for a removed replica to join the ISR never completes.
            ctx.replay(ctx.replicationControl.alterPartitionReassignments(
                reassignmentRequest("switched", 0, 1, 2)).records());

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(0, 1, 2), Replicas.toList(partition.replicas));
            assertEquals(List.of(), Replicas.toList(partition.addingReplicas));
            assertEquals(List.of(), Replicas.toList(partition.removingReplicas));
            assertEquals(NONE_REASSIGNING, ctx.replicationControl.listPartitionReassignments(List.of(
                new ListPartitionReassignmentsTopics().setName("switched")
                    .setPartitionIndexes(List.of(0))), Long.MAX_VALUE));
        }

        @Test
        public void testRetargetStagedReassignmentKeepsCatchUpForAddingReplicaStillRequested() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            Uuid topicId = phase1PartitionWithStagedReassignment(ctx);

            // [1, 3, 4] still asks for broker 3, which holds none of the classic prefix yet. Broker 3
            // must stay in adding so the move waits for it to join the ISR, next to the new broker 4.
            ctx.replay(ctx.replicationControl.alterPartitionReassignments(
                reassignmentRequest("switched", 1, 3, 4)).records());

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(Set.of(3, 4), Set.copyOf(Replicas.toList(partition.addingReplicas)));
            assertEquals(Set.of(0, 2), Set.copyOf(Replicas.toList(partition.removingReplicas)));
            assertFalse(Replicas.contains(partition.isr, 3));
            assertFalse(Replicas.contains(partition.isr, 4));
        }

        @Test
        public void testReassignDisklessPartitionsToFencedBrokerIncludesInIsr() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create topic with RF=2 so we can reassign to a different pair without changing RF
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Fence broker 2
            ctx.fenceBrokers(2);

            // Reassign to brokers 1 (active) and 2 (fenced) — same RF
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1, 2)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0).setErrorMessage(null))))),
                alterResult.response());

            ctx.replay(alterResult.records());

            // Verify replicas include both, and ISR includes all replicas (diskless: data in object storage)
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(1, 2), Replicas.toList(partition.replicas));
            assertEquals(List.of(1, 2), Replicas.toList(partition.isr));
        }

        @Test
        public void testReassignDisklessPartitionsToAllFencedBrokersIsRejected() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            String topic = "foo";
            ctx.createTestTopic(topic, new int[][] {new int[] {0}}, Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Fence broker 1
            ctx.fenceBrokers(1);

            // Reassign to only the fenced broker — should be rejected
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(topic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1)))))));
            assertEquals(new AlterPartitionReassignmentsResponseData()
                    .setErrorMessage(null).setResponses(List.of(
                        new ReassignableTopicResponse().setName(topic).setPartitions(List.of(
                            new ReassignablePartitionResponse().setPartitionIndex(0)
                                .setErrorCode(INVALID_REPLICA_ASSIGNMENT.code())
                                .setErrorMessage("None of the target replicas [1] are active."))))),
                alterResult.response());
        }

        @Test
        public void testPeriodicLeaderBalancingSkipsUnmanagedDisklessTopics() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(false)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            // Create a diskless topic with RF=1 (unmanaged — no manual assignment allowed)
            String disklessTopic = "diskless-foo";
            ctx.createTestTopic(disklessTopic, 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            // Create an imbalanced classic topic to prove the balancer is functional
            CreatableTopicResult classicResult = ctx.createTestTopic(
                "classic-foo", new int[][] {new int[] {0, 1}});
            // Reassign to [1, 0] — makes it imbalanced (preferred=1, leader=0)
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName("classic-foo").setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1, 0)))))));
            ctx.replay(alterResult.records());

            // Balancer produces records for the imbalanced classic topic but NOT for unmanaged diskless
            ControllerResult<Boolean> balanceResult = replication.maybeBalancePartitionLeaders();
            assertEquals(1, balanceResult.records().size(),
                "Balancer should produce exactly one record (classic topic only, not diskless)");

            // Verify only the classic topic was rebalanced
            ctx.replay(balanceResult.records());
            PartitionRegistration classicPartition = replication.getPartition(classicResult.topicId(), 0);
            assertEquals(1, classicPartition.leader,
                "Classic topic leader should move to preferred replica");
        }

        @Test
        public void testPeriodicLeaderBalancingRebalancesManagedDisklessTopics() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1);
            ctx.unfenceBrokers(0, 1);

            // Create a diskless topic with RF=2 (managed replicas)
            String disklessTopic = "diskless-foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                disklessTopic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Reassign to [1, 0] — this changes the preferred replica from 0 to 1
            // but the leader stays at 0 (diskless immediate reassignment doesn't force leader move)
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                replication.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName(disklessTopic).setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).setReplicas(List.of(1, 0)))))));
            ctx.replay(alterResult.records());

            // Verify partition has preferred replica 1 but leader 0 (imbalanced)
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(1, 0), Replicas.toList(partition.replicas));
            assertEquals(0, partition.leader);
            assertFalse(partition.hasPreferredLeader(),
                "Leader should not be the preferred replica after reassignment");

            // Periodic leader balancing SHOULD rebalance managed diskless topics
            ControllerResult<Boolean> balanceResult = replication.maybeBalancePartitionLeaders();
            assertFalse(balanceResult.records().isEmpty(),
                "Periodic leader balancing should rebalance managed diskless topics");

            // Replay balance records and verify leader moved to preferred replica
            ctx.replay(balanceResult.records());
            PartitionRegistration balanced = replication.getPartition(createResult.topicId(), 0);
            assertEquals(1, balanced.leader,
                "Leader should have moved to preferred replica after balancing");
            assertTrue(balanced.hasPreferredLeader(),
                "Partition should now have preferred leader after balancing");
        }

        @Test
        public void testManagedDisklessIsrExpandsOnBrokerUnfenced() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=3
            String disklessTopic = "diskless-foo";
            CreatableTopicResult createResult = ctx.createTestTopic(
                disklessTopic, new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Verify initial ISR = [0, 1, 2]
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(List.of(0, 1, 2), Replicas.toList(partition.isr));
            assertEquals(0, partition.leader);

            // Fence broker 0 (current leader) — ISR shrinks, leader moves
            ctx.fenceBrokers(0);
            partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(2, partition.isr.length, "ISR should shrink on fencing");
            assertNotEquals(0, partition.leader, "Leader should move away from fenced broker");

            // Unfence broker 0 — ISR should expand back to include all replicas
            ctx.unfenceBrokers(0, 1, 2);
            partition = replication.getPartition(createResult.topicId(), 0);
            assertEquals(3, partition.isr.length,
                "ISR should expand back to all replicas after unfencing for diskless managed topics");
            assertTrue(Replicas.contains(partition.isr, 0), "Broker 0 should be back in ISR");
            assertTrue(Replicas.contains(partition.isr, 1), "Broker 1 should be in ISR");
            assertTrue(Replicas.contains(partition.isr, 2), "Broker 2 should be in ISR");
        }

        @Test
        public void testUnfenceExpandsIsrOfBornDisklessButNotSwitchedPartitions() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Born diskless: no classic records anywhere, so a returning replica is current by
            // construction. This is the case handleBrokerUnfenced's expansion exists for.
            Uuid bornId = ctx.createTestTopic("born-diskless", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0).topicId();
            // Switched with a committed seal: records below the seal live only in the replicas'
            // local logs.
            Uuid switchedId = ctx.createTestTopic("switched",
                new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("switched", DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, switchedId, 100L);
            // Mid-switch: the classic log is not frozen yet, so replicas still replicate classically.
            Uuid pendingId = ctx.createTestTopic("switch-pending",
                new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("switch-pending", DISKLESS_ENABLE_CONFIG, "true");
            setClassicToDisklessStartOffset(ctx, pendingId,
                PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING);
            // Phase 2 (committed seal + classicPrefixInRemoteStorage): the classic prefix is in
            // remote storage, so an unfenced replica re-enters ISR like a born-diskless replica.
            Uuid phase2Id = ctx.createTestTopic("switched-phase2",
                new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("switched-phase2", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord phase2Setup = new PartitionChangeRecord()
                .setTopicId(phase2Id)
                .setPartitionId(0);
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            ctx.replay(List.of(new ApiMessageAndVersion(phase2Setup, (short) 0)));

            ctx.fenceBrokers(2);
            for (Uuid topicId : List.of(bornId, switchedId, pendingId, phase2Id)) {
                assertFalse(Replicas.contains(replication.getPartition(topicId, 0).isr, 2),
                    "Broker 2 should leave every ISR on fencing");
            }

            ctx.unfenceBrokers(2);

            assertTrue(Replicas.contains(replication.getPartition(bornId, 0).isr, 2),
                "Born-diskless partitions should still expand ISR on unfence");
            assertTrue(Replicas.contains(replication.getPartition(phase2Id, 0).isr, 2),
                "Phase-2 switched partitions have their classic prefix in remote storage and expand ISR on unfence");
            assertFalse(Replicas.contains(replication.getPartition(switchedId, 0).isr, 2),
                "A phase-1 switched partition should not regain ISR on unfence alone: the classic prefix "
                    + "below the seal is only on local logs, so the replica must earn ISR through "
                    + "AlterPartition once its fetch state reaches the seal");
            assertFalse(Replicas.contains(replication.getPartition(pendingId, 0).isr, 2),
                "A partition mid-switch still replicates classically, so AlterPartition covers it");
            assertEquals(100L,
                replication.getPartition(switchedId, 0).classicToDisklessStartOffset,
                "The seal should be untouched by the unfence path");
        }

        private void setClassicToDisklessStartOffset(
            ReplicationControlTestContext ctx,
            Uuid topicId,
            long classicToDisklessStartOffset
        ) {
            PartitionChangeRecord record = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0);
            record.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(classicToDisklessStartOffset));
            ctx.replay(List.of(new ApiMessageAndVersion(record, (short) 0)));
        }

        @Test
        public void testAddPartitionsAutoPlacement() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=2, 1 partition
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Add 2 more partitions (auto-placement, no manual assignments)
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(3).setAssignments(null)));
            assertEquals(NONE.code(), addResult.response().get(0).errorCode());
            ctx.replay(addResult.records());

            // Verify new partitions have RF=2 (inherited from existing partitions)
            for (int p = 0; p < 3; p++) {
                PartitionRegistration partition = replication.getPartition(createResult.topicId(), p);
                assertNotNull(partition, "Partition " + p + " should exist");
                assertEquals(2, partition.replicas.length,
                    "Partition " + p + " should have RF=2");
                assertTrue(partition.isr.length > 0,
                    "Partition " + p + " should have non-empty ISR");
            }
        }

        @Test
        public void testAddPartitionsManualAssignment() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=2, 1 partition
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Add 1 partition with manual assignment
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(2).setAssignments(List.of(
                        new CreatePartitionsAssignment().setBrokerIds(List.of(1, 2))))));
            assertEquals(NONE.code(), addResult.response().get(0).errorCode());
            ctx.replay(addResult.records());

            // Verify new partition has the specified replicas
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 1);
            assertEquals(List.of(1, 2), Replicas.toList(partition.replicas));
            // ISR should include only active brokers (both are active)
            assertEquals(List.of(1, 2), Replicas.toList(partition.isr));
        }

        @Test
        public void testAddPartitionsIsrIncludesFencedBrokersForDiskless() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=2, 1 partition
            String topic = "foo";
            CreatableTopicResult createResult = ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Fence broker 2
            ctx.fenceBrokers(2);

            // Add 1 partition with manual assignment including fenced broker
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(2).setAssignments(List.of(
                        new CreatePartitionsAssignment().setBrokerIds(List.of(1, 2))))));
            assertEquals(NONE.code(), addResult.response().get(0).errorCode());
            ctx.replay(addResult.records());

            // For diskless topics, ISR includes all replicas regardless of fenced state
            PartitionRegistration partition = replication.getPartition(createResult.topicId(), 1);
            assertEquals(List.of(1, 2), Replicas.toList(partition.replicas));
            assertEquals(List.of(1, 2), Replicas.toList(partition.isr));
        }

        @Test
        public void testAddPartitionsRejectsAllFencedBrokersForDiskless() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            String topic = "foo";
            ctx.createTestTopic(topic, new int[][] {new int[] {0, 1}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);

            // Fence brokers 1 and 2
            ctx.fenceBrokers(1, 2);

            // Add partition with manual assignment where ALL target brokers are fenced
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_PARTITIONS);
            ControllerResult<List<CreatePartitionsTopicResult>> addResult =
                replication.createPartitions(requestContext, List.of(
                    new CreatePartitionsTopic().setName(topic).setCount(2).setAssignments(List.of(
                        new CreatePartitionsAssignment().setBrokerIds(List.of(1, 2))))));
            assertEquals(INVALID_REPLICA_ASSIGNMENT.code(), addResult.response().get(0).errorCode(),
                "Should reject when all target brokers are fenced — no active leader possible");
        }

        @Test
        public void testCreateTopicManualAssignmentRejectsAllFencedBrokersForDiskless() {
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Fence brokers 1 and 2
            ctx.fenceBrokers(1, 2);

            // Create topic with manual assignment where all brokers are fenced — should be rejected
            ctx.createTestTopic("bar", new int[][] {new int[] {1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), INVALID_REPLICA_ASSIGNMENT.code());
        }

        @Test
        public void testNoLeaderElectionOnBrokerFenced_noRacks() {
            // With RF=1 (no racks), when the single replica is fenced, the leader goes offline
            // and no new leader can be elected since there are no other replicas.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                new int[][] {
                    new int[] {0}
                },
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerFenced(0, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader fencing");
            assertArrayEquals(new int[]{0}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after fencing");
        }

        @Test
        public void testLeaderElectionOnBrokerFenced_withRacks() {
            // With RF=3 (racks), when the leader is fenced, a new leader should be elected
            // from the remaining replicas in other racks.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 3,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            PartitionRegistration partitionBefore = replication.getPartition(topicId, 0);
            int originalLeader = partitionBefore.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerFenced(originalLeader, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader fencing");
            assertEquals(3, partition.replicas.length, "Replicas should remain unchanged (RF=3)");
            assertEquals(2, partition.isr.length, "ISR should shrink by 1 after fencing the leader");
            assertNotEquals(originalLeader, partition.leader, "Leader should change after fencing");
            assertTrue(partition.leader >= 0, "A new leader should be elected from remaining replicas");
        }

        @Test
        public void testLeaderElectionRequiresOnlineDirectoryUntilClassicPrefixIsInRemoteStorage() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(MetadataVersion.latestTesting())
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            Uuid dir0 = Uuid.fromString("suitdzfTTdqoWcy8VqmkUg");
            Uuid dir1 = Uuid.fromString("yh3acnzGSeurSTj8aIhOjw");
            Uuid dir2 = Uuid.fromString("OmpmJ8RjQliQlEFht56DwQ");
            ctx.registerBrokersWithDirs(0, List.of(dir0), 1, List.of(dir1), 2, List.of(dir2));
            ctx.unfenceBrokers(0, 1, 2);

            // Phase 1 (committed seal, no flag): broker 1's replica directory is LOST, so fencing
            // leader 0 must skip broker 1 and elect broker 2, and preferred election to broker 1
            // must fail even when broker 1 is the preferred replica.
            Uuid phase1Id = ctx.createTestTopic("phase1",
                new int[][] {new int[] {0, 1, 2}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("phase1", DISKLESS_ENABLE_CONFIG, "true");
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(phase1Id)
                .setPartitionId(0)
                .setDirectories(List.of(dir0, DirectoryId.LOST, dir2)), (short) 1)));
            setClassicToDisklessStartOffset(ctx, phase1Id, 100L);

            // Switch pending (-2, no flag): also requires an online directory.
            Uuid pendingId = ctx.createTestTopic("pending",
                new int[][] {new int[] {0, 1}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("pending", DISKLESS_ENABLE_CONFIG, "true");
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(pendingId)
                .setPartitionId(0)
                .setDirectories(List.of(dir0, DirectoryId.LOST)), (short) 1)));
            setClassicToDisklessStartOffset(ctx, pendingId,
                PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING);

            // Phase 2 (committed seal + flag): skips the directory check like a born-diskless topic,
            // so broker 1 can win election despite DirectoryId.LOST.
            Uuid phase2Id = ctx.createTestTopic("phase2",
                new int[][] {new int[] {0, 1}}, Map.of(), (short) 0).topicId();
            ctx.alterTopicConfig("phase2", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord phase2Setup = new PartitionChangeRecord()
                .setTopicId(phase2Id)
                .setPartitionId(0)
                .setDirectories(List.of(dir0, DirectoryId.LOST));
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
            phase2Setup.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            ctx.replay(List.of(new ApiMessageAndVersion(phase2Setup, (short) 1)));

            List<ApiMessageAndVersion> fenceRecords = new ArrayList<>();
            replication.handleBrokerFenced(0, fenceRecords);
            ctx.replay(fenceRecords);

            assertEquals(2, replication.getPartition(phase1Id, 0).leader,
                "Phase-1 election must skip broker 1 with a LOST directory and elect broker 2");
            assertEquals(-1, replication.getPartition(pendingId, 0).leader,
                "Pending-switch election must reject the only remaining ISR member when its directory is LOST");
            assertEquals(1, replication.getPartition(phase2Id, 0).leader,
                "Phase-2 election uses isActive-only and elects broker 1 even with a LOST directory");

            // Check the 2-arg leaderAcceptorFor overload via electLeader: make broker 1 the
            // preferred replica of phase1 while its directory is still LOST.
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(phase1Id)
                .setPartitionId(0)
                .setReplicas(List.of(1, 2))
                .setIsr(List.of(1, 2))
                .setDirectories(List.of(DirectoryId.LOST, dir2)), (short) 1)));
            List<ApiMessageAndVersion> electRecords = new ArrayList<>();
            ApiError electError = replication.electLeader(
                "phase1", 0, ElectionType.PREFERRED, electRecords);
            assertEquals(Errors.PREFERRED_LEADER_NOT_AVAILABLE, electError.error());
            assertTrue(electRecords.isEmpty());
        }

        @Test
        public void testNoReplicaChangeOnShutdown_noRacks() {
            // With RF=1 (no racks), when the single replica is shutdown, the leader goes offline
            // and no new leader can be elected since there are no other replicas.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                new int[][] {
                    new int[] {0}
                },
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerShutdown(0, true, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after leader shutdown");
            assertArrayEquals(new int[]{0}, partition.isr, "ISR should remain unchanged as there is only one replica");
            assertEquals(-1, partition.leader, "Leader should be offline after shutdown");
        }

        @Test
        public void testReplicaChangeOnShutdown_withRacks() {
            // With RF=3 (racks), when the leader broker is shutdown, the ISR shrinks and a new leader
            // is elected from the remaining replicas in other racks.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                1,
                (short) 3,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            // Capture the actual leader before shutdown
            PartitionRegistration initialPartition = replication.getPartition(topicId, 0);
            int originalLeader = initialPartition.leader;

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerShutdown(originalLeader, true, records);
            ctx.replay(records);

            PartitionRegistration partition = replication.getPartition(topicId, 0);
            assertNotNull(partition, "Partition should exist after broker shutdown");
            assertEquals(3, partition.replicas.length, "Replicas should remain unchanged (RF=3)");
            assertEquals(2, partition.isr.length, "ISR should shrink by 1 after shutdown");
            assertTrue(partition.leader >= 0, "A new leader should be elected from remaining replicas");
            assertNotEquals(originalLeader, partition.leader, "Leader should change after shutdown");
        }

        @Test
        void testDisklessMarksLeaderOfflineOnUnregister_noRacks() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final int numPartitions = 6;
            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                numPartitions,
                (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerUnregistered(0, 100, records);
            ctx.replay(records);

            // All partitions should remain present and keep the original replica/ISR,
            // only the leader should be marked offline if placed on the unregistered broker.
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                assertNotNull(partition, "Partition " + partitionId + " should exist after broker unregistration");
                assertEquals(1, partition.replicas.length, "Replicas [" + Arrays.toString(partition.replicas) + "] should stay unchanged for partition " + partitionId);
                assertEquals(1, partition.isr.length, "ISR [" + Arrays.toString(partition.isr) + "] should stay unchanged for partition " + partitionId);
                if (partition.preferredReplica() == 0) {
                    assertEquals(-1, partition.leader, "Leader should be offline for partition " + partitionId);
                } else {
                    assertTrue(partition.leader > 0, "Leader should be online for partition " + partitionId);
                }
            }
            // Sticking to keep partitions offline, as availability is managed by the Diskless metadata transformation
            // with a fallback to "any node available"; not the KRaft registered metadata.
            // Replicas will be reported as offline, so operators are aware of the underprovisioning, and can act on it.
            // If they need to move the replicas, they can do that using regular tooling.
        }

        @Test
        void testDisklessMarksLeaderOfflineOnUnregister_withRacks() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            final int numPartitions = 6;
            CreatableTopicResult createResult = ctx.createTestTopic(
                "foo",
                numPartitions,
                (short) 3,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
            final Uuid topicId = createResult.topicId();

            List<ApiMessageAndVersion> records = new ArrayList<>();
            replication.handleBrokerUnregistered(0, 100, records);
            ctx.replay(records);

            // All partitions should remain present with original replicas.
            // ISR should shrink and leaders should move to other brokers.
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replication.getPartition(topicId, partitionId);
                assertNotNull(partition, "Partition " + partitionId + " should exist after broker unregistration");
                assertEquals(3, partition.replicas.length, "Replicas should stay unchanged for partition " + partitionId);
                assertEquals(2, partition.isr.length, "ISR should shrink to 2 for partition " + partitionId);
                assertTrue(partition.leader > 0, "Leader should remain online for partition " + partitionId);
            }
        }

        @Test
        void testManualReplicaAssignmentsShouldBeAllowed() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Expectation: providing manual replica assignments for a diskless topic with managed-replicas should be allowed.
            ctx.createTestTopic(
                "foo",
                new int[][] {new int[] {0, 1}, new int[] {1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"),
                NONE.code()
            );
        }

        @Test
        void testCreateDisklessTopicWithExplicitRF() {
            // Verify that explicit RF=2 is honored (not overridden to rack count or rejected).
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokersWithRacks(0, "a", 1, "b", 2, "c");
            ctx.unfenceBrokers(0, 1, 2);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(new CreatableTopic().setName("foo")
                .setNumPartitions(2).setReplicationFactor((short) 2)
                .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection(List.of(
                    new CreateTopicsRequestData.CreatableTopicConfig()
                        .setName(DISKLESS_ENABLE_CONFIG)
                        .setValue("true")
                ).iterator())));

            ControllerResult<CreateTopicsResponseData> result =
                replication.createTopics(requestContext, request, Set.of("foo"), false);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            assertEquals(2, result.response().topics().find("foo").replicationFactor());
            assertEquals(2, result.response().topics().find("foo").numPartitions());

            ctx.replay(result.records());
            PartitionRegistration partition = replication.getPartition(
                ((TopicRecord) result.records().get(0).message()).topicId(), 0);
            assertEquals(2, partition.replicas.length, "RF=2 should be honored");
            assertEquals(2, partition.isr.length, "All replicas should be in ISR");
        }

        @Test
        void testCreateDisklessTopicWithRFExceedingBrokerCount() {
            // Verify that RF > broker count fails with standard Kafka error.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(new CreatableTopic().setName("foo")
                .setNumPartitions(1).setReplicationFactor((short) 5)
                .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection(List.of(
                    new CreateTopicsRequestData.CreatableTopicConfig()
                        .setName(DISKLESS_ENABLE_CONFIG)
                        .setValue("true")
                ).iterator())));

            ControllerResult<CreateTopicsResponseData> result =
                replication.createTopics(requestContext, request, Set.of("foo"), false);
            assertEquals(Errors.INVALID_REPLICATION_FACTOR.code(),
                result.response().topics().find("foo").errorCode());
        }

        @Test
        void testCreateDisklessTopicWithRFGreaterThanOneRejectedWhenManagedDisabled() {
            // When managed replicas is disabled, RF > 1 should be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(false)
                .build();
            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.CREATE_TOPICS);
            CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(new CreatableTopic().setName("foo")
                .setNumPartitions(1).setReplicationFactor((short) 2)
                .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection(List.of(
                    new CreateTopicsRequestData.CreatableTopicConfig()
                        .setName(DISKLESS_ENABLE_CONFIG)
                        .setValue("true")
                ).iterator())));

            ControllerResult<CreateTopicsResponseData> result =
                replication.createTopics(requestContext, request, Set.of("foo"), false);
            assertEquals(Errors.INVALID_REPLICATION_FACTOR.code(),
                result.response().topics().find("foo").errorCode());
        }

        @Test
        public void testUnfenceExpandsIsrAndClearsElr() {
            // Regression test: expandIsrForDisklessManagedPartitions must reconcile ELR so that
            // a broker added back to ISR on unfence is removed from ELR (ISR ∩ ELR = ∅, KIP-966).
            MetadataVersion metadataVersion = MetadataVersion.latestTesting();
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setMetadataVersion(metadataVersion)
                .setIsElrEnabled(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();

            ReplicationControlManager replication = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            // Create a diskless topic with RF=3 and minISR=3 so any fencing drives ISR below minISR.
            CreatableTopicResult createResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}}, Map.of(DISKLESS_ENABLE_CONFIG, "true"), (short) 0);
            ctx.alterTopicConfig("foo", TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "3");
            Uuid topicId = createResult.topicId();

            // Fence broker 2: ISR shrinks to {0, 1}, ELR gets {2} (ISR < minISR=3).
            ctx.fenceBrokers(2);
            PartitionRegistration afterFence = replication.getPartition(topicId, 0);
            assertFalse(Replicas.contains(afterFence.isr, 2), "broker 2 must be out of ISR after fencing");
            assertTrue(Replicas.contains(afterFence.elr, 2), "broker 2 must be in ELR after fencing");

            // Unfence broker 2: expandIsrForDisklessManagedPartitions fires.
            ctx.unfenceBrokers(2);
            PartitionRegistration afterUnfence = replication.getPartition(topicId, 0);

            // ISR must contain broker 2 again.
            assertTrue(Replicas.contains(afterUnfence.isr, 2), "broker 2 must be back in ISR after unfencing");
            // ELR must NOT contain broker 2 — ISR ∩ ELR = ∅ invariant (KIP-966).
            assertFalse(Replicas.contains(afterUnfence.elr, 2), "broker 2 must not be in ELR after ISR expansion");
        }
    }

    @Nested
    class DisklessRemoteStorageConsolidationTests {

        @Test
        void testAutoEnableRemoteStorageOnDisklessTopicCreation() {
            // When consolidation is enabled and a diskless topic is created with explicit
            // diskless.enable=true but no remote.storage.enable, auto-persist it.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            assertTrue(result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .anyMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG) && r.value().equals("true")),
                "ConfigRecord for remote.storage.enable=true should be persisted");
        }

        @Test
        void testAutoEnableRemoteStorageViaDefaultDisklessEnable() {
            // When defaultDisklessEnable=true and topic is created with no explicit configs,
            // remote.storage.enable=true is still auto-persisted.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection()));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            List<ConfigRecord> configRecords = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .toList();
            assertTrue(configRecords.stream()
                .anyMatch(r -> r.name().equals(DISKLESS_ENABLE_CONFIG) && r.value().equals("true")),
                "ConfigRecord for diskless.enable=true should be persisted via defaultDisklessEnable");
            assertTrue(configRecords.stream()
                .anyMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG) && r.value().equals("true")),
                "ConfigRecord for remote.storage.enable=true should be persisted via defaultDisklessEnable");
        }

        @Test
        void testExplicitRemoteStorageEnableDoesNotDuplicate() {
            // When the request already includes remote.storage.enable=true,
            // no duplicate ConfigRecord is produced.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(REMOTE_LOG_STORAGE_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            long remoteStorageConfigCount = result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .filter(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG))
                .count();
            assertEquals(1, remoteStorageConfigCount,
                "Only one ConfigRecord for remote.storage.enable should exist (no duplicate)");
        }

        @Test
        void testSystemTopicExcludedFromAutoEnable() {
            // System topics are never diskless, so remote.storage.enable should not be auto-added
            // even when defaultDisklessEnable=true and consolidation is enabled.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            request.topics().add(new CreatableTopic()
                .setName(Topic.GROUP_METADATA_TOPIC_NAME)
                .setNumPartitions(1)
                .setReplicationFactor((short) 1)
                .setConfigs(new CreateTopicsRequestData.CreatableTopicConfigCollection()));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of(Topic.GROUP_METADATA_TOPIC_NAME), false);
            assertEquals(NONE.code(), result.response().topics().find(Topic.GROUP_METADATA_TOPIC_NAME).errorCode());
            assertTrue(result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .noneMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG)),
                "System topics should not get remote.storage.enable ConfigRecord");
        }

        @Test
        void testConsolidationDisabledDoesNotAutoEnable() {
            // When consolidation is disabled, remote.storage.enable is not auto-added
            // even for diskless topics.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(false)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            assertTrue(result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .noneMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG)),
                "remote.storage.enable should not be auto-added when consolidation is disabled");
        }

        @Test
        void testExplicitRemoteStorageFalseRejected() {
            // Creating a diskless topic with remote.storage.enable=false when consolidation
            // is enabled must fail — the controller rejects the invalid combination.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(REMOTE_LOG_STORAGE_ENABLE_CONFIG)
                .setValue("false"));
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().topics().find("foo").errorCode(),
                "Diskless topic with remote.storage.enable=false should be rejected");
        }

        @Test
        void testDefaultDisklessEnableRejectsRemoteLogCopyDisable() {
            // log.diskless.enable is applied after LogConfig validation. A create that only
            // sets remote.log.copy.disable=true must still be rejected, because the controller
            // would persist diskless.enable=true and remote.storage.enable=true.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx, "foo",
                Map.of(REMOTE_LOG_COPY_DISABLE_CONFIG, "true"));
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().topics().find("foo").errorCode());
            assertEquals(
                "Consolidating diskless topics require `remote.log.copy.disable=false` because WAL pruning requires remote copies.",
                result.response().topics().find("foo").errorMessage());
            assertTrue(result.records().isEmpty());
        }

        @Test
        void testExplicitDisklessRejectsRemoteLogCopyDisable() {
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx, "foo",
                Map.of(
                    DISKLESS_ENABLE_CONFIG, "true",
                    REMOTE_LOG_COPY_DISABLE_CONFIG, "true"));
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().topics().find("foo").errorCode());
            assertTrue(result.records().isEmpty());
        }

        @Test
        void testConsolidationDisabledAllowsRemoteLogCopyDisable() {
            // Without consolidation the topic stays pure diskless, and WAL retention deletes its batches.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(false)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx, "foo",
                Map.of(REMOTE_LOG_COPY_DISABLE_CONFIG, "true"));
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            List<ConfigRecord> configRecords = configRecords(result);
            assertTrue(configRecords.stream()
                .anyMatch(r -> r.name().equals(DISKLESS_ENABLE_CONFIG) && r.value().equals("true")));
            assertTrue(configRecords.stream()
                .noneMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG)));
            assertTrue(configRecords.stream()
                .anyMatch(r -> r.name().equals(REMOTE_LOG_COPY_DISABLE_CONFIG) && r.value().equals("true")));
        }

        @Test
        void testSystemTopicAllowsRemoteLogCopyDisableWhenDefaultDiskless() {
            // System topics are never diskless, so the broker default must not reject copy disable.
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx,
                Topic.GROUP_METADATA_TOPIC_NAME, Map.of(REMOTE_LOG_COPY_DISABLE_CONFIG, "true"));
            assertEquals(NONE.code(), result.response().topics().find(Topic.GROUP_METADATA_TOPIC_NAME).errorCode());
            List<ConfigRecord> configRecords = configRecords(result);
            assertTrue(configRecords.stream()
                .anyMatch(r -> r.name().equals(DISKLESS_ENABLE_CONFIG) && r.value().equals("false")));
            assertTrue(configRecords.stream()
                .noneMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG)));
        }

        @ParameterizedTest
        @ValueSource(strings = {"explicit", "default", "force"})
        void testValidationSeesAutoEnabledRemoteStorage(String disklessSource) {
            // LogConfig checks the local retention only for tiered topics, so the validated configs
            // must include the remote.storage.enable=true that the controller persists.
            final RecordingConfigurationValidator validator = new RecordingConfigurationValidator(false);
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDefaultDisklessEnable(disklessSource.equals("default"))
                .setDisklessForceEnabled(disklessSource.equals("force"))
                .setDisklessForceIncludeTopicRegexes(List.of("foo"))
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .setConfigurationValidator(validator)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final Map<String, String> topicConfigs = disklessSource.equals("explicit")
                ? Map.of(DISKLESS_ENABLE_CONFIG, "true")
                : Map.of();
            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx, "foo", topicConfigs);
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            assertEquals("true", validator.validatedConfigs("foo").get(REMOTE_LOG_STORAGE_ENABLE_CONFIG));
            assertEquals(1, configRecords(result).stream()
                .filter(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG) && r.value().equals("true"))
                .count());
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        void testInvalidAutoEnabledRemoteStorageRejectsCreate(boolean validateOnly) {
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .setConfigurationValidator(new RecordingConfigurationValidator(true))
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final CreateTopicsRequestData request = new CreateTopicsRequestData().setValidateOnly(validateOnly);
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue("true"));
            request.topics().add(new CreatableTopic()
                .setName("foo")
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));

            final ControllerResult<CreateTopicsResponseData> result = ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false);
            assertEquals(Errors.INVALID_CONFIG.code(), result.response().topics().find("foo").errorCode());
            assertEquals(RecordingConfigurationValidator.REJECTION, result.response().topics().find("foo").errorMessage());
            assertTrue(result.records().isEmpty());
        }

        @Test
        void testClassicTopicValidationDoesNotSeeRemoteStorage() {
            final RecordingConfigurationValidator validator = new RecordingConfigurationValidator(false);
            final ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true)
                .setConfigurationValidator(validator)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            final ControllerResult<CreateTopicsResponseData> result = createTopicWithConfigs(ctx, "foo",
                Map.of(SEGMENT_BYTES_CONFIG, "1048576"));
            assertEquals(NONE.code(), result.response().topics().find("foo").errorCode());
            assertFalse(validator.validatedConfigs("foo").containsKey(REMOTE_LOG_STORAGE_ENABLE_CONFIG));
            assertTrue(configRecords(result).stream()
                .noneMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG)));
        }

        /**
         * Records the configs that the controller validates for each topic. If {@code rejectRemoteStorage}
         * is true, rejects every topic with {@code remote.storage.enable=true}, the way LogConfig rejects a
         * tiered topic whose local retention is larger than its retention.
         */
        private static final class RecordingConfigurationValidator implements ConfigurationValidator {
            static final String REJECTION = "Rejected remote.storage.enable=true";

            private final boolean rejectRemoteStorage;
            private final Map<String, Map<String, String>> validated = new HashMap<>();

            RecordingConfigurationValidator(boolean rejectRemoteStorage) {
                this.rejectRemoteStorage = rejectRemoteStorage;
            }

            @Override
            public void validate(ConfigResource resource) { }

            @Override
            public void validate(ConfigResource resource, Map<String, String> newConfigs, Map<String, String> existingConfigs) {
                validated.put(resource.name(), Map.copyOf(newConfigs));
                if (rejectRemoteStorage && "true".equals(newConfigs.get(REMOTE_LOG_STORAGE_ENABLE_CONFIG))) {
                    throw new ConfigException(REJECTION);
                }
            }

            Map<String, String> validatedConfigs(String topicName) {
                assertTrue(validated.containsKey(topicName), "The controller should validate the configs of " + topicName);
                return validated.get(topicName);
            }
        }

        private ControllerResult<CreateTopicsResponseData> createTopicWithConfigs(
            ReplicationControlTestContext ctx,
            String topicName,
            Map<String, String> topicConfigs
        ) {
            final CreateTopicsRequestData request = new CreateTopicsRequestData();
            final CreateTopicsRequestData.CreatableTopicConfigCollection configs =
                new CreateTopicsRequestData.CreatableTopicConfigCollection();
            topicConfigs.forEach((name, value) -> configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
                .setName(name)
                .setValue(value)));
            request.topics().add(new CreatableTopic()
                .setName(topicName)
                .setNumPartitions(-1)
                .setReplicationFactor((short) -1)
                .setConfigs(configs));
            return ctx.replicationControl.createTopics(
                anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of(topicName), false);
        }

        private List<ConfigRecord> configRecords(ControllerResult<CreateTopicsResponseData> result) {
            return result.records().stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .toList();
        }

        // ---- classic-to-diskless switch: auto-enable remote-storage atomically ----

        private ReplicationControlTestContext.Builder consolidationSwitchCtxBuilder() {
            return new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessAllowFromClassicEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(true);
        }

        private Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> setDisklessTrue(String topic) {
            return Map.of(new ConfigResource(ConfigResource.Type.TOPIC, topic),
                Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
        }

        @Test
        void testSwitchInjectsRemoteStorageEnableForClassicUntiered() {
            // A classic-untiered topic switching to diskless gets remote.storage.enable=true injected
            // into the incremental AlterConfigs request, so it is validated and persisted in the same
            // atomic batch as diskless.enable (mirroring topic creation).
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(setDisklessTrue("foo"));

            Entry<AlterConfigOp.OpType, String> rs = augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            assertNotNull(rs, "remote.storage.enable should be injected on the switch");
            assertEquals(AlterConfigOp.OpType.SET, rs.getKey());
            assertEquals("true", rs.getValue());
            // diskless.enable is preserved untouched
            assertEquals("true", augmented.get(resource).get(DISKLESS_ENABLE_CONFIG).getValue());
        }

        @Test
        void testSwitchDoesNotDuplicateRemoteStorageForClassicTiered() {
            // A classic-tiered topic (remote.storage.enable already true) switching to diskless must NOT
            // get a second remote.storage.enable change injected — RS is already on.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"), NONE.code());

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = setDisklessTrue("foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input);

            // No augmentation: returns the original map unchanged.
            assertSame(input, augmented);
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            assertFalse(augmented.get(resource).containsKey(REMOTE_LOG_STORAGE_ENABLE_CONFIG));
        }

        @Test
        void testSwitchPreservesExplicitRemoteStorageInRequest() {
            // When the switch request already carries remote.storage.enable explicitly, it is left as-is
            // (validation rejects an explicit false; an explicit true needs no help).
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "false")));

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input);
            assertSame(input, augmented);
            assertEquals("false", augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG).getValue());
        }

        @Test
        void testSwitchInjectsRemoteStorageEnableWhenRequestDeletesIt() {
            // A switch request that DELETEs remote.storage.enable would leave the topic untiered
            // diskless. The DELETE is not treated as "provided": remote.storage.enable=true is
            // injected (overwriting the DELETE) so the switch stays atomic.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, null)));

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input);

            Entry<AlterConfigOp.OpType, String> rs = augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            assertEquals(AlterConfigOp.OpType.SET, rs.getKey(), "the DELETE should be overwritten with a SET");
            assertEquals("true", rs.getValue());
        }

        @Test
        void testSwitchInjectsRemoteStorageEnableWhenRequestSetsNullValue() {
            // A valueless SET (null value) on remote.storage.enable strips the override just like a
            // DELETE, so it is not treated as "provided": remote.storage.enable=true is injected
            // (overwriting the null SET) to keep the switch atomic.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, null)));

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input);

            Entry<AlterConfigOp.OpType, String> rs = augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            assertEquals(AlterConfigOp.OpType.SET, rs.getKey());
            assertEquals("true", rs.getValue(), "a null-valued SET should be overwritten with SET true");
        }

        @Test
        void testSwitchOverridesRemoteStorageDeleteForClassicTiered() {
            // A classic-tiered topic (remote.storage.enable already true) whose switch request DELETEs
            // remote.storage.enable must still get true injected: the DELETE would otherwise strip the
            // existing override and leave the topic untiered diskless.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"), NONE.code());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, null)));

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input);

            Entry<AlterConfigOp.OpType, String> rs = augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            assertEquals(AlterConfigOp.OpType.SET, rs.getKey(), "the DELETE should be overwritten with a SET");
            assertEquals("true", rs.getValue());
        }

        @Test
        void testSwitchInjectsRemoteStorageEnableWhenConsolidationDisabled() {
            // The injection is gated on the switch flag, not consolidation: even with consolidation off,
            // a classic-untiered switch gets remote.storage.enable=true, so a switched topic is never
            // untiered diskless. It consolidates once consolidation is enabled (which requires the switch
            // flag), without any remote-storage re-enable step.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessAllowFromClassicEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(false)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(setDisklessTrue("foo"));

            Entry<AlterConfigOp.OpType, String> rs = augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG);
            assertNotNull(rs, "remote.storage.enable should be injected on the switch even without consolidation");
            assertEquals(AlterConfigOp.OpType.SET, rs.getKey());
            assertEquals("true", rs.getValue());
        }

        @Test
        void testSwitchNoInjectionWhenAllowFromClassicDisabled() {
            // The switch flag gates the injection: with allow-from-classic off there is no switch to
            // augment (the switch itself is rejected elsewhere), so the request is returned unchanged.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, false)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(false)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = setDisklessTrue("foo");
            assertSame(input, ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input));
        }

        @Test
        void testSwitchNoInjectionForAlreadyDisklessTopic() {
            // A topic that is already diskless is not "switching"; no RS change is injected.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> input = setDisklessTrue("foo");
            assertSame(input, ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(input));
        }

        @Test
        void testLegacyAlterConfigsSwitchInjectsRemoteStorageEnableForClassicUntiered() {
            // Legacy AlterConfigs API (full config map) on a classic-untiered topic switching to diskless
            // also injects remote.storage.enable=true.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> input = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG, "true"));
            Map<ConfigResource, Map<String, String>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(input);

            assertEquals("true", augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG),
                "remote.storage.enable should be injected on the legacy AlterConfigs switch");
            assertEquals("true", augmented.get(resource).get(DISKLESS_ENABLE_CONFIG));
        }

        @Test
        void testLegacyAlterConfigsSwitchRepinsRemoteStorageForClassicTiered() {
            // A classic-tiered topic (remote.storage.enable already true) switched via legacy AlterConfigs
            // that omits remote.storage.enable: the full-map replace would implicitly delete the override
            // and leave the topic untiered diskless. Injection re-pins remote.storage.enable=true. The
            // injected value equals the stored value, so no config record results; it only keeps the key
            // present so it is not implicitly deleted.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"), NONE.code());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> input = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG, "true"));
            Map<ConfigResource, Map<String, String>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(input);

            assertEquals("true", augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG),
                "remote.storage.enable must be re-pinned so the full-map replace does not delete it");
            assertEquals("true", augmented.get(resource).get(DISKLESS_ENABLE_CONFIG));
        }

        @Test
        void testLegacyAlterConfigsSwitchInjectsRemoteStorageEnableWhenValueIsNull() {
            // A legacy switch request carrying remote.storage.enable with a null value would strip the
            // override on the full-map replace, so it is injected as true (not treated as "provided").
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<String, String> configs = new HashMap<>();
            configs.put(DISKLESS_ENABLE_CONFIG, "true");
            configs.put(REMOTE_LOG_STORAGE_ENABLE_CONFIG, null);
            Map<ConfigResource, Map<String, String>> input = Map.of(resource, configs);

            Map<ConfigResource, Map<String, String>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(input);

            assertEquals("true", augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG),
                "a null remote.storage.enable value must be overwritten with true");
        }

        @Test
        void testLegacyAlterConfigsSwitchPreservesExplicitRemoteStorageFalse() {
            // An explicit remote.storage.enable=false in a legacy switch request is left as-is (not
            // overwritten) so validation rejects the contradictory switch (diskless with remote off).
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> input = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, "true",
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false"));
            Map<ConfigResource, Map<String, String>> augmented =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(input);

            assertSame(input, augmented);
            assertEquals("false", augmented.get(resource).get(REMOTE_LOG_STORAGE_ENABLE_CONFIG));
        }

        @Test
        void testLegacyAlterConfigsImplicitDisklessDeletionRejectedNoHalfState() {
            // A legacy AlterConfigs that omits diskless.enable on a classic topic (cluster default
            // diskless) would implicitly delete the classic pin. That implicit switch is rejected up
            // front, matching the incremental DELETE guard. Even though remote-storage injection runs
            // before validation, the whole request is rejected, so no config records and no switch-pending
            // markers are produced — no half-applied state.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder()
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), NONE.code());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            // Legacy request omits diskless.enable (only carries an unrelated config).
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(
                resource, Map.of(SEGMENT_BYTES_CONFIG, "1048576"));

            // Drive the same wiring QuorumController.legacyAlterConfigs uses.
            Map<ConfigResource, Map<String, String>> effective =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(newConfigs);
            ControllerResult<Map<ConfigResource, ApiError>> configResult =
                ctx.configurationControl.legacyAlterConfigs(effective, false, false,
                    r -> ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(r, effective));

            assertEquals(Errors.INVALID_CONFIG, configResult.response().get(resource).error(),
                "Implicit diskless.enable deletion via legacy AlterConfigs must be rejected");
            assertTrue(configResult.response().get(resource).message().contains("not allowed to delete"),
                "Expected delete-rejection message, got: " + configResult.response().get(resource).message());
            assertTrue(configResult.records().isEmpty(),
                "Rejected legacy AlterConfigs must not emit config records");

            List<ApiMessageAndVersion> migrationRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStartedForLegacyAlterConfigs(
                    effective, configResult.response());
            assertTrue(migrationRecords.isEmpty(),
                "Rejected implicit switch must not emit switch-pending markers");
        }

        @Test
        void testSwitchCommitsRemoteStorageDisklessAndPendingInOneBatch() {
            // The load-bearing invariant: on a classic-untiered switch, the augmented
            // remote.storage.enable=true ConfigRecord, the diskless.enable=true ConfigRecord,
            // and the per-partition PENDING PartitionChangeRecords must all land in ONE atomic batch.
            // This drives the same wiring QuorumController.incrementalAlterConfigs uses
            // (augment, validate, then merge with the marker records),
            // and asserts all three record kinds co-commit.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult foo = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}, new int[] {1, 2, 0}});
            Uuid topicId = foo.topicId();

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> requested = setDisklessTrue("foo");

            // 1. Augment before validating (QuorumController step 1).
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> effective =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(requested);

            // 2. Validate + generate config records (QuorumController step 2).
            ControllerResult<Map<ConfigResource, ApiError>> configResult =
                ctx.configurationControl.incrementalAlterConfigs(effective, false, false,
                    resource -> ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, effective));
            assertEquals(ApiError.NONE,
                configResult.response().get(new ConfigResource(ConfigResource.Type.TOPIC, "foo")));

            // 3. Generate the per-partition switch-pending markers (QuorumController step 3).
            List<ApiMessageAndVersion> migrationRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(effective, configResult.response());

            // 4. Merge into the one batch QuorumController commits via ControllerResult.atomicOf.
            List<ApiMessageAndVersion> batch = new ArrayList<>();
            batch.addAll(configResult.records());
            batch.addAll(migrationRecords);

            List<ConfigRecord> configRecords = batch.stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .toList();
            assertTrue(configRecords.stream()
                    .anyMatch(r -> r.name().equals(DISKLESS_ENABLE_CONFIG) && r.value().equals("true")),
                "diskless.enable=true ConfigRecord must be in the batch");
            assertTrue(configRecords.stream()
                    .anyMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG) && r.value().equals("true")),
                "remote.storage.enable=true ConfigRecord must be in the batch");

            List<PartitionChangeRecord> pendingRecords = batch.stream()
                .filter(m -> m.message() instanceof PartitionChangeRecord)
                .map(m -> (PartitionChangeRecord) m.message())
                .filter(r -> r.topicId().equals(topicId))
                .filter(r -> InitDisklessLogFields.decodeClassicToDisklessStartOffset(r.unknownTaggedFields())
                    == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
                .toList();
            assertEquals(2, pendingRecords.size(),
                "both partitions must get a PENDING PartitionChangeRecord in the same batch");

            // Replaying the whole batch leaves a coherent diskless topic (no half-applied state).
            ctx.replay(batch);
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
        }

        // Topic type flags padded with whitespace

        /**
         * Rejects disabling diskless the way {@code LogConfig} does. {@code ConfigDef} trims the requested
         * value before it parses it, and {@code LogConfig} reads the stored value as is.
         */
        private static final class DisableDisklessValidator implements ConfigurationValidator {
            @Override
            public void validate(ConfigResource resource) { }

            @Override
            public void validate(ConfigResource resource, Map<String, String> newConfigs, Map<String, String> existingConfigs) {
                boolean wasDiskless = Boolean.parseBoolean(existingConfigs.getOrDefault(DISKLESS_ENABLE_CONFIG, "false"));
                boolean isDiskless = Boolean.parseBoolean(newConfigs.getOrDefault(DISKLESS_ENABLE_CONFIG, "false").trim());
                if (wasDiskless && !isDiskless) {
                    throw new ConfigException("It is invalid to disable diskless.");
                }
            }
        }

        private record AlterOutcome(ApiError error, List<ApiMessageAndVersion> batch) {
            long switchPendingMarkers() {
                return batch.stream()
                    .filter(m -> m.message() instanceof PartitionChangeRecord)
                    .map(m -> (PartitionChangeRecord) m.message())
                    .filter(r -> InitDisklessLogFields.decodeClassicToDisklessStartOffset(r.unknownTaggedFields())
                        == PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)
                    .count();
            }
        }

        // Drives and commits the same three steps as QuorumController.incrementalAlterConfigs.
        private AlterOutcome incrementalAlterAndCommit(ReplicationControlTestContext ctx, String topic, String key, String value) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> requested = Map.of(resource,
                Map.of(key, new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, value)));
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> effective =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(requested);
            ControllerResult<Map<ConfigResource, ApiError>> configResult =
                ctx.configurationControl.incrementalAlterConfigs(effective, false, false,
                    r -> ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(r, effective));
            List<ApiMessageAndVersion> batch = new ArrayList<>(configResult.records());
            batch.addAll(ctx.replicationControl.markClassicToDisklessSwitchStarted(effective, configResult.response()));
            batch.addAll(ctx.replicationControl.markConsolidationStarted(effective, configResult.response()));
            ctx.replay(batch);
            return new AlterOutcome(configResult.response().get(resource), batch);
        }

        // Drives and commits the same three steps as QuorumController.legacyAlterConfigs.
        private AlterOutcome legacyAlterAndCommit(ReplicationControlTestContext ctx, String topic, Map<String, String> configs) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Map<ConfigResource, Map<String, String>> requested = Map.of(resource, configs);
            Map<ConfigResource, Map<String, String>> effective =
                ctx.replicationControl.maybeAddRemoteStorageEnableForLegacyAlterConfigs(requested);
            ControllerResult<Map<ConfigResource, ApiError>> configResult =
                ctx.configurationControl.legacyAlterConfigs(effective, false, false,
                    r -> ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(r, effective));
            List<ApiMessageAndVersion> batch = new ArrayList<>(configResult.records());
            batch.addAll(ctx.replicationControl.markClassicToDisklessSwitchStartedForLegacyAlterConfigs(
                effective, configResult.response()));
            batch.addAll(ctx.replicationControl.markConsolidationStartedForLegacyAlterConfigs(
                effective, configResult.response()));
            ctx.replay(batch);
            return new AlterOutcome(configResult.response().get(resource), batch);
        }

        private String storedTopicConfig(ReplicationControlTestContext ctx, String topic, String key) {
            return ctx.configurationControl.currentTopicConfig(topic).get(key);
        }

        @Test
        void testPaddedThenCanonicalDisklessEnableOnBornDisklessTopicStartsNoSwitch() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code()).topicId();

            AlterOutcome padded = incrementalAlterAndCommit(ctx, "foo", DISKLESS_ENABLE_CONFIG, " true");
            AlterOutcome canonical = incrementalAlterAndCommit(ctx, "foo", DISKLESS_ENABLE_CONFIG, "true");

            assertEquals(0, padded.switchPendingMarkers() + canonical.switchPendingMarkers());
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(ApiError.NONE, canonical.error());
            assertEquals("true", storedTopicConfig(ctx, "foo", DISKLESS_ENABLE_CONFIG));
        }

        @Test
        void testPaddedThenFalseDisklessEnableKeepsDisklessEnabled() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder()
                .setConfigurationValidator(new DisableDisklessValidator())
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            AlterOutcome padded = incrementalAlterAndCommit(ctx, "foo", DISKLESS_ENABLE_CONFIG, " true");
            AlterOutcome disable = incrementalAlterAndCommit(ctx, "foo", DISKLESS_ENABLE_CONFIG, "false");

            assertEquals("true", storedTopicConfig(ctx, "foo", DISKLESS_ENABLE_CONFIG));
            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(Errors.INVALID_CONFIG, disable.error().error());
        }

        @Test
        void testPaddedDisklessEnableOnClassicTopicIsRejectedWhenSwitchIsAllowed() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            AlterOutcome padded = incrementalAlterAndCommit(ctx, "foo", DISKLESS_ENABLE_CONFIG, " true");

            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(List.of(), padded.batch());
            assertFalse(ctx.configurationControl.currentTopicConfig("foo").containsKey(DISKLESS_ENABLE_CONFIG));
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
        }

        @Test
        void testLegacyPaddedThenCanonicalDisklessEnableOnBornDisklessTopicStartsNoSwitch() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code()).topicId();

            AlterOutcome padded = legacyAlterAndCommit(ctx, "foo",
                Map.of(DISKLESS_ENABLE_CONFIG, " true", REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"));
            AlterOutcome canonical = legacyAlterAndCommit(ctx, "foo",
                Map.of(DISKLESS_ENABLE_CONFIG, "true", REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"));

            assertEquals(0, padded.switchPendingMarkers() + canonical.switchPendingMarkers());
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(ApiError.NONE, canonical.error());
            assertEquals("true", storedTopicConfig(ctx, "foo", DISKLESS_ENABLE_CONFIG));
        }

        @Test
        void testLegacyPaddedThenFalseDisklessEnableKeepsDisklessEnabled() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder()
                .setConfigurationValidator(new DisableDisklessValidator())
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            AlterOutcome padded = legacyAlterAndCommit(ctx, "foo",
                Map.of(DISKLESS_ENABLE_CONFIG, " true", REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"));
            AlterOutcome disable = legacyAlterAndCommit(ctx, "foo",
                Map.of(DISKLESS_ENABLE_CONFIG, "false", REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"));

            assertEquals("true", storedTopicConfig(ctx, "foo", DISKLESS_ENABLE_CONFIG));
            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(Errors.INVALID_CONFIG, disable.error().error());
        }

        @Test
        void testPaddedRemoteStorageEnableOnDisklessTopicIsRejected() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});

            AlterOutcome padded = incrementalAlterAndCommit(ctx, "foo", REMOTE_LOG_STORAGE_ENABLE_CONFIG, " true");

            assertEquals(Errors.INVALID_CONFIG, padded.error().error());
            assertEquals(List.of(), padded.batch());
            assertFalse(ctx.configurationControl.currentTopicConfig("foo").containsKey(REMOTE_LOG_STORAGE_ENABLE_CONFIG));
        }

        @Test
        void testCreateTopicWithPaddedDisklessEnableIsRejected() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, " true"), Errors.INVALID_CONFIG.code());
        }

        private Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> setRemoteTrue(String topic) {
            return Map.of(new ConfigResource(ConfigResource.Type.TOPIC, topic),
                Map.of(REMOTE_LOG_STORAGE_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
        }

        private Uuid seedDisklessWithoutRemote(ReplicationControlTestContext ctx, String topic, int[][] replicas) {
            CreatableTopicResult result = ctx.createTestTopic(topic, replicas);
            // Replay bypasses LogConfig validation so we can represent a pre-consolidation
            // born-diskless topic (diskless.enable=true, remote.storage.enable absent, no seal).
            ctx.alterTopicConfig(topic, DISKLESS_ENABLE_CONFIG, "true");
            return result.topicId();
        }

        @Test
        void testLateRemoteEnableBumpsLeaderEpochWithoutSeal() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = seedDisklessWithoutRemote(ctx, "foo",
                new int[][] {new int[] {0, 1, 2}, new int[] {1, 2, 0}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> configChanges = setRemoteTrue("foo");
            Map<ConfigResource, ApiError> configResults = Map.of(resource, ApiError.NONE);

            int[] epochsBefore = new int[2];
            for (int i = 0; i < 2; i++) {
                epochsBefore[i] = ctx.replicationControl.getPartition(topicId, i).leaderEpoch;
            }

            List<ApiMessageAndVersion> records =
                ctx.replicationControl.markConsolidationStarted(configChanges, configResults);
            assertEquals(2, records.size());
            for (ApiMessageAndVersion message : records) {
                assertInstanceOf(PartitionChangeRecord.class, message.message());
                PartitionChangeRecord record = (PartitionChangeRecord) message.message();
                assertEquals(topicId, record.topicId());
                assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                    InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
                int expectedLeader = ctx.replicationControl.getPartition(topicId, record.partitionId()).leader;
                assertEquals(expectedLeader, record.leader());
            }

            ctx.replay(records);
            for (int i = 0; i < 2; i++) {
                PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, i);
                assertEquals(epochsBefore[i] + 1, partition.leaderEpoch);
                assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                    partition.classicToDisklessStartOffset);
            }
        }

        @Test
        void testLateRemoteEnableCommitsConfigAndEpochBumpInOneBatch() {
            // Drive the same wiring QuorumController.incrementalAlterConfigs uses
            // (validate, then merge config records with the epoch-bump PartitionChangeRecords).
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = seedDisklessWithoutRemote(ctx, "foo",
                new int[][] {new int[] {0, 1, 2}, new int[] {1, 2, 0}});

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> requested = setRemoteTrue("foo");
            ControllerResult<Map<ConfigResource, ApiError>> configResult =
                ctx.configurationControl.incrementalAlterConfigs(requested, false, false,
                    resource -> ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, requested));
            assertEquals(ApiError.NONE,
                configResult.response().get(new ConfigResource(ConfigResource.Type.TOPIC, "foo")));

            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(requested, configResult.response());
            assertTrue(switchRecords.isEmpty(),
                "already-diskless topics must not emit classic-to-diskless switch pending markers");

            List<ApiMessageAndVersion> consolidationRecords =
                ctx.replicationControl.markConsolidationStarted(requested, configResult.response());

            List<ApiMessageAndVersion> batch = new ArrayList<>();
            batch.addAll(configResult.records());
            batch.addAll(switchRecords);
            batch.addAll(consolidationRecords);

            List<ConfigRecord> configRecords = batch.stream()
                .filter(m -> m.message() instanceof ConfigRecord)
                .map(m -> (ConfigRecord) m.message())
                .toList();
            assertTrue(configRecords.stream()
                    .anyMatch(r -> r.name().equals(REMOTE_LOG_STORAGE_ENABLE_CONFIG) && r.value().equals("true")),
                "remote.storage.enable=true ConfigRecord must be in the batch");

            List<PartitionChangeRecord> epochBumps = batch.stream()
                .filter(m -> m.message() instanceof PartitionChangeRecord)
                .map(m -> (PartitionChangeRecord) m.message())
                .filter(r -> r.topicId().equals(topicId))
                .toList();
            assertEquals(2, epochBumps.size(),
                "both partitions must get a leader-epoch bump in the same batch");
            for (PartitionChangeRecord record : epochBumps) {
                assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                    InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
            }

            int epochBefore = ctx.replicationControl.getPartition(topicId, 0).leaderEpoch;
            ctx.replay(batch);
            assertEquals(epochBefore + 1, ctx.replicationControl.getPartition(topicId, 0).leaderEpoch);
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
        }

        @Test
        void testLateRemoteEnableSkippedWhenConsolidationDisabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .setDisklessRemoteStorageConsolidationEnabled(false)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});

            List<ApiMessageAndVersion> records = ctx.replicationControl.markConsolidationStarted(
                setRemoteTrue("foo"),
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"), ApiError.NONE));
            assertTrue(records.isEmpty());
        }

        @Test
        void testLateRemoteEnableSkippedWhenTopicIsNotDiskless() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            List<ApiMessageAndVersion> records = ctx.replicationControl.markConsolidationStarted(
                setRemoteTrue("foo"),
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"), ApiError.NONE));
            assertTrue(records.isEmpty(),
                "classic topics enabling remote storage must not emit a consolidation epoch bump");
        }

        @Test
        void testLateRemoteEnableSkippedWhenRemoteAlreadyEnabled() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});
            ctx.alterTopicConfig("foo", REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true");

            List<ApiMessageAndVersion> records = ctx.replicationControl.markConsolidationStarted(
                setRemoteTrue("foo"),
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"), ApiError.NONE));
            assertTrue(records.isEmpty());
        }

        @Test
        void testLateRemoteEnableSkippedWhenConfigFailed() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});

            List<ApiMessageAndVersion> records = ctx.replicationControl.markConsolidationStarted(
                setRemoteTrue("foo"),
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"),
                    new ApiError(Errors.INVALID_CONFIG, "bad config")));
            assertTrue(records.isEmpty());
        }

        @Test
        void testLateRemoteEnableSkippedOnClassicToDisklessSwitch() {
            // A classic topic switching to diskless in the same request sets remote.storage.enable
            // via injection. The switch-pending records already bump the leader epoch.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            Map<ConfigResource, Map<String, Entry<AlterConfigOp.OpType, String>>> effective =
                ctx.replicationControl.maybeAddRemoteStorageEnableForSwitch(setDisklessTrue("foo"));
            List<ApiMessageAndVersion> consolidationRecords =
                ctx.replicationControl.markConsolidationStarted(effective,
                    Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"), ApiError.NONE));
            assertTrue(consolidationRecords.isEmpty());
        }

        @Test
        void testLateRemoteEnableViaLegacyAlterConfigs() {
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            // Legacy full-map replace must keep diskless.enable=true or the override is deleted.
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG, "true",
                    REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"));
            Map<ConfigResource, ApiError> configResults = Map.of(resource, ApiError.NONE);

            int epochBefore = ctx.replicationControl.getPartition(topicId, 0).leaderEpoch;
            List<ApiMessageAndVersion> records =
                ctx.replicationControl.markConsolidationStartedForLegacyAlterConfigs(newConfigs, configResults);
            assertEquals(1, records.size());
            ctx.replay(records);
            assertEquals(epochBefore + 1, ctx.replicationControl.getPartition(topicId, 0).leaderEpoch);
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET,
                ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
        }

        @Test
        void testLateRemoteEnableOnSwitchedTopicWithSealPreservesSeal() {
            // Pre-atomic-switch metadata: diskless with a committed seal and remote storage off.
            // Enabling remote bumps the epoch so the Failed reconciler re-runs, and the seal stays.
            ReplicationControlTestContext ctx = consolidationSwitchCtxBuilder().build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = seedDisklessWithoutRemote(ctx, "foo", new int[][] {new int[] {0, 1, 2}});

            PartitionRegistration beforeSeal = ctx.replicationControl.getPartition(topicId, 0);
            PartitionChangeRecord sealRecord = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0)
                .setLeader(beforeSeal.leader);
            sealRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
            ctx.replay(List.of(new ApiMessageAndVersion(sealRecord, (short) 0)));
            assertEquals(100L, ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);

            int epochBefore = ctx.replicationControl.getPartition(topicId, 0).leaderEpoch;
            List<ApiMessageAndVersion> records = ctx.replicationControl.markConsolidationStarted(
                setRemoteTrue("foo"),
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"), ApiError.NONE));
            assertEquals(1, records.size());
            ctx.replay(records);

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(epochBefore + 1, after.leaderEpoch);
            assertEquals(100L, after.classicToDisklessStartOffset);
        }
    }

    @Nested
    class InitDisklessLogTests {
        private void markSwitchPending(ReplicationControlTestContext ctx, Uuid topicId, int partitionId) {
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(partitionId);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));
        }

        private InitDisklessLogRequestData singlePartitionRequest(
            int brokerId,
            long brokerEpoch,
            Uuid topicId,
            int partitionId,
            long classicToDisklessStartOffset,
            int leaderEpoch,
            List<InitDisklessLogRequestData.ProducerState> producerStates
        ) {
            InitDisklessLogRequestData request = new InitDisklessLogRequestData()
                .setBrokerId(brokerId)
                .setBrokerEpoch(brokerEpoch);
            InitDisklessLogRequestData.TopicData topicData = new InitDisklessLogRequestData.TopicData()
                .setTopicId(topicId);
            InitDisklessLogRequestData.PartitionData partitionData = new InitDisklessLogRequestData.PartitionData()
                .setPartitionId(partitionId)
                .setDisklessStartOffset(classicToDisklessStartOffset)
                .setLeaderEpoch(leaderEpoch);
            partitionData.producerStates().addAll(producerStates);
            topicData.partitions().add(partitionData);
            request.topics().add(topicData);
            return request;
        }

        @Test
        public void testInitDisklessLogSuccess() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, partition.classicToDisklessStartOffset);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0,
                defaultBrokerEpoch(0),
                topicId,
                0,
                100L,
                partition.leaderEpoch,
                List.of(new InitDisklessLogRequestData.ProducerState()
                    .setProducerId(42L)
                    .setProducerEpoch((short) 1)
                    .setBaseSequence(0)
                    .setLastSequence(5)
                    .setAssignedOffset(200L)
                    .setBatchMaxTimestamp(1000L))
            );

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(1, result.records().size());
            assertInstanceOf(PartitionChangeRecord.class, result.records().get(0).message());

            PartitionChangeRecord record = (PartitionChangeRecord) result.records().get(0).message();
            assertEquals(topicId, record.topicId());
            assertEquals(0, record.partitionId());
            assertEquals(100L, InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
            // The change record captures the partition's current leader epoch as the diskless leader epoch.
            assertEquals(partition.leaderEpoch,
                InitDisklessLogFields.decodeDisklessLeaderEpoch(record.unknownTaggedFields()));

            List<InitDisklessLogFields.ProducerStateEntry> producerStates =
                InitDisklessLogFields.decodeProducerStates(record.unknownTaggedFields());
            assertEquals(1, producerStates.size());
            assertEquals(42L, producerStates.get(0).producerId());
            assertEquals((short) 1, producerStates.get(0).producerEpoch());
            assertEquals(0, producerStates.get(0).baseSequence());
            assertEquals(5, producerStates.get(0).lastSequence());
            assertEquals(200L, producerStates.get(0).assignedOffset());
            assertEquals(1000L, producerStates.get(0).batchMaxTimestamp());

            InitDisklessLogResponseData response = result.response();
            assertEquals(1, response.topics().size());
            assertEquals(topicId, response.topics().get(0).topicId());
            assertEquals(1, response.topics().get(0).partitions().size());
            assertEquals(0, response.topics().get(0).partitions().get(0).partitionId());
            assertEquals(NONE.code(), response.topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogReplayUpdatesDisklessFields() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 42L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);
            ctx.replay(result.records());

            PartitionRegistration updatedPartition = replicationControl.getPartition(topicId, 0);
            assertEquals(42L, updatedPartition.classicToDisklessStartOffset);
            assertTrue(updatedPartition.disklessProducerStates.isEmpty());
            assertEquals(partition.leaderEpoch, updatedPartition.disklessLeaderEpoch);
            assertEquals(partition.leaderEpoch, updatedPartition.initialDisklessLeaderEpoch);
        }

        @Test
        public void testInitDisklessLogUnknownTopicId() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);

            Uuid unknownTopicId = Uuid.randomUuid();
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), unknownTopicId, 0, 100L, 0, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(UNKNOWN_TOPIC_ID.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogUnknownPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 99, 100L, 0, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(UNKNOWN_TOPIC_OR_PARTITION.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogStaleBrokerEpoch() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = new InitDisklessLogRequestData()
                .setBrokerId(0)
                .setBrokerEpoch(defaultBrokerEpoch(0) - 1);

            assertThrows(StaleBrokerEpochException.class,
                () -> replicationControl.initDisklessLog(requestContext, request));
        }

        @Test
        public void testInitDisklessLogHigherLeaderEpoch() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, partition.leaderEpoch + 10, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(NOT_CONTROLLER.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogLowerLeaderEpoch() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
            assertTrue(partition.leaderEpoch > 0 || partition.leaderEpoch == 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, partition.leaderEpoch - 1, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(FENCED_LEADER_EPOCH.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogNotLeader() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
            int notLeaderId = (partition.leader == 0) ? 1 : 0;

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                notLeaderId, defaultBrokerEpoch(notLeaderId), topicId, 0, 100L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(INVALID_REQUEST.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogNegativeStartOffset() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, -1L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(INVALID_REQUEST.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogAlreadyInitializedPartitionRejected() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData firstRequest = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> firstResult =
                replicationControl.initDisklessLog(requestContext, firstRequest);
            assertEquals(1, firstResult.records().size());
            assertEquals(NONE.code(),
                firstResult.response().topics().get(0).partitions().get(0).errorCode());
            ctx.replay(firstResult.records());

            PartitionRegistration updatedPartition = replicationControl.getPartition(topicId, 0);
            InitDisklessLogRequestData secondRequest = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 200L, updatedPartition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> secondResult =
                replicationControl.initDisklessLog(requestContext, secondRequest);

            assertEquals(0, secondResult.records().size());
            assertEquals(INVALID_REQUEST.code(),
                secondResult.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogNotSwitchPendingRejected() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            // The partition is not switch-pending (default -1), so InitDisklessLog must be rejected.
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, partition.classicToDisklessStartOffset);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(0, result.records().size());
            assertEquals(INVALID_REQUEST.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogNonClassicTopicPartiallyInitialized() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic(
                "foo", 2, (short) 1, Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            markSwitchPending(ctx, topicId, 1);
            PartitionRegistration partition0 = replicationControl.getPartition(topicId, 0);
            int leader0 = partition0.leader;

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);

            // Initialize partition 0
            InitDisklessLogRequestData firstRequest = singlePartitionRequest(
                leader0, defaultBrokerEpoch(leader0), topicId, 0, 100L, partition0.leaderEpoch, List.of());
            ControllerResult<InitDisklessLogResponseData> firstResult =
                replicationControl.initDisklessLog(requestContext, firstRequest);
            assertEquals(1, firstResult.records().size());
            assertEquals(NONE.code(),
                firstResult.response().topics().get(0).partitions().get(0).errorCode());
            ctx.replay(firstResult.records());

            // Try to re-initialize partition 0 — should be rejected because classicToDisklessStartOffset is already set
            PartitionRegistration updatedPartition0 = replicationControl.getPartition(topicId, 0);
            InitDisklessLogRequestData secondRequest = singlePartitionRequest(
                leader0, defaultBrokerEpoch(leader0), topicId, 0, 200L, updatedPartition0.leaderEpoch, List.of());
            ControllerResult<InitDisklessLogResponseData> secondResult =
                replicationControl.initDisklessLog(requestContext, secondRequest);
            assertEquals(0, secondResult.records().size());
            assertEquals(INVALID_REQUEST.code(),
                secondResult.response().topics().get(0).partitions().get(0).errorCode());

            // Partition 1 has not been initialized yet — should be accepted
            PartitionRegistration partition1 = replicationControl.getPartition(topicId, 1);
            int leader1 = partition1.leader;
            InitDisklessLogRequestData thirdRequest = singlePartitionRequest(
                leader1, defaultBrokerEpoch(leader1), topicId, 1, 300L, partition1.leaderEpoch, List.of());
            ControllerResult<InitDisklessLogResponseData> thirdResult =
                replicationControl.initDisklessLog(requestContext, thirdRequest);
            assertEquals(1, thirdResult.records().size());
            assertEquals(NONE.code(),
                thirdResult.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogExplicitClassicTopicAccepted() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic(
                "foo", 1, (short) 1, Map.of(DISKLESS_ENABLE_CONFIG, "false"), NONE.code());

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
            int leaderId = partition.leader;

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                leaderId, defaultBrokerEpoch(leaderId), topicId, 0, 100L, partition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(1, result.records().size());
            assertEquals(NONE.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());
        }

        @Test
        public void testInitDisklessLogMultipleProducerStates() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition = replicationControl.getPartition(topicId, 0);

            List<InitDisklessLogRequestData.ProducerState> producerStates = List.of(
                new InitDisklessLogRequestData.ProducerState()
                    .setProducerId(1L)
                    .setProducerEpoch((short) 0)
                    .setBaseSequence(0)
                    .setLastSequence(10)
                    .setAssignedOffset(100L)
                    .setBatchMaxTimestamp(5000L),
                new InitDisklessLogRequestData.ProducerState()
                    .setProducerId(2L)
                    .setProducerEpoch((short) 3)
                    .setBaseSequence(5)
                    .setLastSequence(15)
                    .setAssignedOffset(200L)
                    .setBatchMaxTimestamp(6000L),
                new InitDisklessLogRequestData.ProducerState()
                    .setProducerId(3L)
                    .setProducerEpoch((short) 1)
                    .setBaseSequence(0)
                    .setLastSequence(0)
                    .setAssignedOffset(300L)
                    .setBatchMaxTimestamp(7000L)
            );

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 50L, partition.leaderEpoch, producerStates);

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(1, result.records().size());
            PartitionChangeRecord record = (PartitionChangeRecord) result.records().get(0).message();
            assertEquals(50L, InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
            List<InitDisklessLogFields.ProducerStateEntry> decodedStates =
                InitDisklessLogFields.decodeProducerStates(record.unknownTaggedFields());
            assertEquals(3, decodedStates.size());

            assertEquals(NONE.code(), result.response().topics().get(0).partitions().get(0).errorCode());

            ctx.replay(result.records());
            PartitionRegistration updatedPartition = replicationControl.getPartition(topicId, 0);
            assertEquals(50L, updatedPartition.classicToDisklessStartOffset);
            assertEquals(3, updatedPartition.disklessProducerStates.size());
            assertEquals(1L, updatedPartition.disklessProducerStates.get(0).producerId());
            assertEquals((short) 0, updatedPartition.disklessProducerStates.get(0).producerEpoch());
            assertEquals(0, updatedPartition.disklessProducerStates.get(0).baseSequence());
            assertEquals(10, updatedPartition.disklessProducerStates.get(0).lastSequence());
            assertEquals(100L, updatedPartition.disklessProducerStates.get(0).assignedOffset());
            assertEquals(5000L, updatedPartition.disklessProducerStates.get(0).batchMaxTimestamp());
            assertEquals(2L, updatedPartition.disklessProducerStates.get(1).producerId());
            assertEquals(3L, updatedPartition.disklessProducerStates.get(2).producerId());
        }

        private InitDisklessLogRequestData.PartitionData partitionDataWithProducerStates(
            int partitionId,
            int leaderEpoch,
            int entries
        ) {
            InitDisklessLogRequestData.PartitionData partitionData = new InitDisklessLogRequestData.PartitionData()
                .setPartitionId(partitionId)
                .setDisklessStartOffset(50L)
                .setLeaderEpoch(leaderEpoch);
            for (int i = 0; i < entries; i++) {
                partitionData.producerStates().add(new InitDisklessLogRequestData.ProducerState()
                    .setProducerId(i)
                    .setProducerEpoch((short) 0)
                    .setBaseSequence(0)
                    .setLastSequence(0)
                    .setAssignedOffset(i)
                    .setBatchMaxTimestamp(1000L));
            }
            return partitionData;
        }

        private static long serializedSize(List<ApiMessageAndVersion> records) {
            return records.stream()
                .mapToLong(record ->
                    MessageUtil.toVersionPrefixedByteBuffer(record.version(), record.message()).remaining())
                .sum();
        }

        @Test
        public void testInitDisklessLogDefersPartitionsOverTheMetadataBatchLimit() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            int numPartitions = 6;
            int[][] assignments = new int[numPartitions][];
            Arrays.fill(assignments, new int[] {0, 1, 2});
            Uuid topicId = ctx.createTestTopic("foo", assignments).topicId();

            // Two partitions fit in the limit and a third doesn't. All six exceed the Raft batch size.
            int entriesPerPartition = InitDisklessLogFields.MAX_PRODUCER_STATE_ENTRIES * 2 / 5;
            InitDisklessLogRequestData.TopicData topicData = new InitDisklessLogRequestData.TopicData()
                .setTopicId(topicId);
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                markSwitchPending(ctx, topicId, partitionId);
                topicData.partitions().add(partitionDataWithProducerStates(
                    partitionId, replicationControl.getPartition(topicId, partitionId).leaderEpoch, entriesPerPartition));
            }
            InitDisklessLogRequestData request = new InitDisklessLogRequestData()
                .setBrokerId(0)
                .setBrokerEpoch(defaultBrokerEpoch(0));
            request.topics().add(topicData);
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);

            List<ApiMessageAndVersion> allRecords = new ArrayList<>();
            for (int round = 0; round < numPartitions / 2; round++) {
                ControllerResult<InitDisklessLogResponseData> result =
                    replicationControl.initDisklessLog(requestContext, request);

                // Each request commits the next two partitions and defers the ones after them.
                assertEquals(2, result.records().size());
                assertTrue(serializedSize(result.records()) < KafkaRaftClient.MAX_BATCH_SIZE_BYTES / 2 + 1024);
                for (InitDisklessLogResponseData.PartitionResponse response :
                        result.response().topics().get(0).partitions()) {
                    int partitionId = response.partitionId();
                    short expected;
                    if (partitionId < 2 * round) {
                        // An earlier request already committed the seal.
                        expected = INVALID_REQUEST.code();
                    } else if (partitionId < 2 * round + 2) {
                        expected = NONE.code();
                    } else {
                        expected = RECORD_LIST_TOO_LARGE.code();
                    }
                    assertEquals(expected, response.errorCode(), "partition " + partitionId + " in round " + round);
                }
                ctx.replay(result.records());
                allRecords.addAll(result.records());
            }

            assertTrue(serializedSize(allRecords) > KafkaRaftClient.MAX_BATCH_SIZE_BYTES);
            for (int partitionId = 0; partitionId < numPartitions; partitionId++) {
                PartitionRegistration partition = replicationControl.getPartition(topicId, partitionId);
                assertEquals(50L, partition.classicToDisklessStartOffset);
                assertEquals(entriesPerPartition, partition.disklessProducerStates.size());
            }
        }

        @Test
        public void testInitDisklessLogRejectsPartitionOverTheProducerStateLimit() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();
            markSwitchPending(ctx, topicId, 0);
            int leaderEpoch = replicationControl.getPartition(topicId, 0).leaderEpoch;
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);

            // One entry over the limit: the controller writes no record and keeps the switch pending.
            InitDisklessLogRequestData tooLarge = new InitDisklessLogRequestData()
                .setBrokerId(0)
                .setBrokerEpoch(defaultBrokerEpoch(0));
            tooLarge.topics().add(new InitDisklessLogRequestData.TopicData().setTopicId(topicId));
            tooLarge.topics().get(0).partitions().add(partitionDataWithProducerStates(
                0, leaderEpoch, InitDisklessLogFields.MAX_PRODUCER_STATE_ENTRIES + 1));
            ControllerResult<InitDisklessLogResponseData> rejected =
                replicationControl.initDisklessLog(requestContext, tooLarge);
            assertEquals(List.of(), rejected.records());
            assertEquals(RECORD_LIST_TOO_LARGE.code(),
                rejected.response().topics().get(0).partitions().get(0).errorCode());
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
                replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);

            // At the limit: the controller accepts the partition, and its record fits in a Raft batch.
            InitDisklessLogRequestData atLimit = new InitDisklessLogRequestData()
                .setBrokerId(0)
                .setBrokerEpoch(defaultBrokerEpoch(0));
            atLimit.topics().add(new InitDisklessLogRequestData.TopicData().setTopicId(topicId));
            atLimit.topics().get(0).partitions().add(partitionDataWithProducerStates(
                0, leaderEpoch, InitDisklessLogFields.MAX_PRODUCER_STATE_ENTRIES));
            ControllerResult<InitDisklessLogResponseData> accepted =
                replicationControl.initDisklessLog(requestContext, atLimit);
            assertEquals(1, accepted.records().size());
            assertEquals(NONE.code(), accepted.response().topics().get(0).partitions().get(0).errorCode());
            assertTrue(serializedSize(accepted.records()) < KafkaRaftClient.MAX_BATCH_SIZE_BYTES / 2 + 1024);
        }

        @Test
        public void testInitDisklessLogAcceptsSwitchPendingPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}});

            Uuid topicId = createTopicResult.topicId();

            // Simulate switch pending by replaying a PartitionChangeRecord with -2
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));

            PartitionRegistration pendingPartition = replicationControl.getPartition(topicId, 0);
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, pendingPartition.classicToDisklessStartOffset);

            // InitDisklessLog should succeed even though classicToDisklessStartOffset is -2
            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData request = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, pendingPartition.leaderEpoch, List.of());

            ControllerResult<InitDisklessLogResponseData> result =
                replicationControl.initDisklessLog(requestContext, request);

            assertEquals(1, result.records().size());
            assertEquals(NONE.code(),
                result.response().topics().get(0).partitions().get(0).errorCode());

            ctx.replay(result.records());
            PartitionRegistration updatedPartition = replicationControl.getPartition(topicId, 0);
            assertEquals(100L, updatedPartition.classicToDisklessStartOffset);
        }

        @Test
        public void testMarkClassicToDisklessSwitchStartedSuccess() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}, new int[] {1, 2, 0}});

            Uuid topicId = createTopicResult.topicId();

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            Map<ConfigResource, ApiError> configResults = Map.of(resource, ApiError.NONE);

            List<ApiMessageAndVersion> records =
                replicationControl.markClassicToDisklessSwitchStarted(configChanges, configResults);

            assertEquals(2, records.size());
            for (int i = 0; i < 2; i++) {
                assertInstanceOf(PartitionChangeRecord.class, records.get(i).message());
                PartitionChangeRecord record = (PartitionChangeRecord) records.get(i).message();
                assertEquals(topicId, record.topicId());
                assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
                    InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
                // Leader must be set to force epoch bump on broker
                int partitionId = record.partitionId();
                int expectedLeader = replicationControl.getPartition(topicId, partitionId).leader;
                assertEquals(expectedLeader, record.leader());
            }

            int[] epochsBefore = new int[2];
            for (int i = 0; i < 2; i++) {
                epochsBefore[i] = replicationControl.getPartition(topicId, i).leaderEpoch;
            }

            ctx.replay(records);
            for (int i = 0; i < 2; i++) {
                PartitionRegistration partition = replicationControl.getPartition(topicId, i);
                assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
                    partition.classicToDisklessStartOffset);
                // Leader epoch must be bumped to trigger makeLeader on broker
                assertEquals(epochsBefore[i] + 1, partition.leaderEpoch);
            }
        }

        @Test
        public void testMarkClassicToDisklessSwitchStartedSkipsIneligibleChanges() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setDisklessStorageSystemEnabled(true)
                .build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("classic-topic", new int[][] {new int[] {0, 1, 2}});
            ctx.createTestTopic("already-diskless", 1, (short) 1,
                Map.of(DISKLESS_ENABLE_CONFIG, "true"), NONE.code());

            ConfigResource classicTopic = new ConfigResource(ConfigResource.Type.TOPIC, "classic-topic");
            ConfigResource alreadyDiskless = new ConfigResource(ConfigResource.Type.TOPIC, "already-diskless");
            ConfigResource brokerResource = new ConfigResource(ConfigResource.Type.BROKER, "0");
            ConfigResource unknownTopic = new ConfigResource(ConfigResource.Type.TOPIC, "no-such-topic");

            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = new java.util.HashMap<>();
            // Config error on the topic
            configChanges.put(classicTopic, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            // Already-diskless topic
            configChanges.put(alreadyDiskless, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            // Non-TOPIC resource
            configChanges.put(brokerResource, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            // Unknown topic
            configChanges.put(unknownTopic, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            Map<ConfigResource, ApiError> configResults = new java.util.HashMap<>();
            configResults.put(classicTopic, new ApiError(Errors.INVALID_REQUEST, "bad config"));
            configResults.put(alreadyDiskless, ApiError.NONE);
            configResults.put(brokerResource, ApiError.NONE);
            configResults.put(unknownTopic, ApiError.NONE);

            List<ApiMessageAndVersion> records =
                replicationControl.markClassicToDisklessSwitchStarted(configChanges, configResults);
            assertEquals(0, records.size());

            // Also verify DELETE op and SET to "false" are skipped
            configChanges.clear();
            configResults.clear();
            configChanges.put(classicTopic, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, "true")));
            configResults.put(classicTopic, ApiError.NONE);

            records = replicationControl.markClassicToDisklessSwitchStarted(configChanges, configResults);
            assertEquals(0, records.size());

            configChanges.put(classicTopic, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "false")));

            records = replicationControl.markClassicToDisklessSwitchStarted(configChanges, configResults);
            assertEquals(0, records.size());
        }

        @Test
        public void testMarkClassicToDisklessSwitchStartedSkipsAlreadyInitializedPartitions() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder().build();
            ReplicationControlManager replicationControl = ctx.replicationControl;
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            CreatableTopicResult createTopicResult = ctx.createTestTopic("foo",
                new int[][] {new int[] {0, 1, 2}, new int[] {1, 2, 0}});

            Uuid topicId = createTopicResult.topicId();
            markSwitchPending(ctx, topicId, 0);
            PartitionRegistration partition0 = replicationControl.getPartition(topicId, 0);

            ControllerRequestContext requestContext = anonymousContextFor(ApiKeys.ALTER_PARTITION);
            InitDisklessLogRequestData initRequest = singlePartitionRequest(
                0, defaultBrokerEpoch(0), topicId, 0, 100L, partition0.leaderEpoch, List.of());
            ControllerResult<InitDisklessLogResponseData> initResult =
                replicationControl.initDisklessLog(requestContext, initRequest);
            ctx.replay(initResult.records());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            Map<ConfigResource, ApiError> configResults = Map.of(resource, ApiError.NONE);

            List<ApiMessageAndVersion> records =
                replicationControl.markClassicToDisklessSwitchStarted(configChanges, configResults);

            // Only partition 1 should be marked — partition 0 was already initialized
            assertEquals(1, records.size());
            PartitionChangeRecord record = (PartitionChangeRecord) records.get(0).message();
            assertEquals(topicId, record.topicId());
            assertEquals(1, record.partitionId());
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
                InitDisklessLogFields.decodeClassicToDisklessStartOffset(record.unknownTaggedFields()));
        }

        /**
         * Builds a classic topic that carries no {@code diskless.enable} override on a cluster
         * where {@code log.diskless.enable=true}. A topic reaches that state when it is created
         * while {@code log.diskless.enable} is false and the create request omits
         * {@code diskless.enable}, and an operator turns the cluster default on afterwards.
         */
        private ReplicationControlTestContext classicTopicWithoutDisklessOverride(String topicName) {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic(topicName, new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);
            // createTopics always persists the override while the default is true, so strip it to
            // reach the state of a topic that predates the flip.
            ctx.replay(List.of(new ApiMessageAndVersion(new ConfigRecord()
                .setResourceType(ConfigResource.Type.TOPIC.id())
                .setResourceName(topicName)
                .setName(DISKLESS_ENABLE_CONFIG)
                .setValue(null), (short) 0)));
            return ctx;
        }

        @Test
        public void testUnrelatedConfigChangeAcceptedOnClassicTopicWithoutDisklessOverride() {
            ReplicationControlTestContext ctx = classicTopicWithoutDisklessOverride("foo");
            // Under-replicate the partition: a switch precondition that must not apply here,
            // because the request never asks for a switch.
            ctx.fenceBrokers(2);
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");

            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "1")));
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(
                resource, Map.of(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, "1"));

            assertEquals(ApiError.NONE,
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges));
            assertEquals(ApiError.NONE,
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs));
        }

        @Test
        public void testUncleanLeaderElectionAcceptedOnClassicTopicWithoutDisklessOverride() {
            ReplicationControlTestContext ctx = classicTopicWithoutDisklessOverride("foo");
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");

            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"));

            assertEquals(ApiError.NONE,
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges));
            assertEquals(ApiError.NONE,
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs));
        }

        @Test
        public void testExplicitSwitchStillValidatedOnClassicTopicWithoutDisklessOverride() {
            ReplicationControlTestContext ctx = classicTopicWithoutDisklessOverride("foo");
            ctx.fenceBrokers(2);
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");

            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG, "true"));

            ApiError incrementalError =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);
            ApiError legacyError =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, incrementalError.error());
            assertTrue(incrementalError.message().contains("under-replicated"),
                "Expected 'under-replicated' in: " + incrementalError.message());
            assertEquals(incrementalError, legacyError);
        }

        @Test
        public void testSwitchRejectedWhenPartitionIsOffline() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            // Fence all brokers to make the partition offline
            ctx.fenceBrokers(0, 1, 2);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("offline"), "Expected 'offline' in: " + error.message());
        }

        @Test
        public void testSwitchRejectedWhenReassignmentInProgress() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2, 3);
            ctx.unfenceBrokers(0, 1, 2, 3);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            // Start a reassignment
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                ctx.replicationControl.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName("foo").setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0).
                                setReplicas(List.of(1, 2, 3)))))));
            ctx.replay(alterResult.records());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("reassignment"), "Expected 'reassignment' in: " + error.message());
        }

        @Test
        public void testSwitchRejectedWhenUnderReplicated() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Shrink ISR to make it under-replicated (fence one broker then unfence it without rejoining ISR)
            ctx.fenceBrokers(2);
            // Now partition has ISR < replicas but still has a leader
            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            assertTrue(partition.hasLeader());
            assertTrue(partition.isr.length < partition.replicas.length);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("under-replicated"), "Expected 'under-replicated' in: " + error.message());
        }

        @Test
        public void testSwitchRejectedWhenElrIsNonEmpty() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "3")
                .setIsElrEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Fence broker 2 — ISR drops below minISR (3), so broker 2 goes to ELR
            ctx.fenceBrokers(2);
            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            assertTrue(partition.elr.length > 0,
                "Expected ELR to be non-empty after fencing with minISR=3, got elr=" +
                Arrays.toString(partition.elr));

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("non-empty ELR"),
                "Expected 'non-empty ELR' in: " + error.message());
        }

        @Test
        public void testSwitchRejectedWhenLastKnownElrIsNonEmpty() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "3")
                .setIsElrEnabled(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Fence broker 2 — ISR drops below minISR (3), so broker 2 goes to ELR
            ctx.fenceBrokers(2);
            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            assertTrue(partition.elr.length > 0 || partition.lastKnownElr.length > 0,
                "Expected ELR or lastKnownElr to be non-empty after fencing, got elr=" +
                Arrays.toString(partition.elr) + " lastKnownElr=" + Arrays.toString(partition.lastKnownElr));

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("ELR") || error.message().contains("last-known ELR"),
                "Expected 'ELR' or 'last-known ELR' in: " + error.message());
        }

        @Test
        public void testSwitchRejectedWhenRecovering() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Fence brokers 1, 2 to shrink ISR to [0]
            ctx.fenceBrokers(1, 2);
            // Fence broker 0 to make partition leaderless
            ctx.fenceBrokers(0, 1, 2);
            // Unfence broker 1 to trigger unclean election (RECOVERING state)
            ctx.unfenceBrokers(1);

            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            assertEquals(LeaderRecoveryState.RECOVERING, partition.leaderRecoveryState);

            // Disable unclean leader election so the unclean check doesn't fire first
            ctx.replay(ctx.configurationControl.incrementalAlterConfigs(
                Map.of(new ConfigResource(ConfigResource.Type.TOPIC, "foo"),
                    Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                        new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "false"))),
                false, false).records());

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("recovering"),
                "Expected 'recovering' in: " + error.message());
        }

        @Test
        public void testMaybeTriggerUncleanElectionSkipsPendingSwitchPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Shrink ISR to just [0] by fencing brokers 1 and 2, then unfence them
            // so they are unfenced replicas (non-ISR) eligible for unclean election.
            ctx.fenceBrokers(1, 2);
            ctx.unfenceBrokers(1, 2);
            PartitionRegistration partitionBefore = ctx.replicationControl.getPartition(fooId, 0);
            assertEquals(0, partitionBefore.leader);
            assertEquals(1, partitionBefore.isr.length, "ISR should be shrunk to just the leader");

            // Mark the partition as switch pending
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);

            // Fence the leader (broker 0) — partition becomes leaderless.
            // Brokers 1 and 2 are unfenced replicas eligible for unclean election.
            ctx.fenceBrokers(0);
            PartitionRegistration partitionAfterFence = ctx.replicationControl.getPartition(fooId, 0);
            assertFalse(partitionAfterFence.hasLeader(),
                "Partition should be leaderless because the pending-switch guard " +
                "prevented unclean election during fencing");

            // Explicitly call maybeTriggerUncleanLeaderElection — should also be skipped
            List<ApiMessageAndVersion> electionRecords = new ArrayList<>();
            ctx.replicationControl.maybeTriggerUncleanLeaderElectionForLeaderlessPartitions(
                electionRecords, Integer.MAX_VALUE);

            assertEquals(0, electionRecords.size(),
                "Expected no unclean election for partition with pending switch");
        }

        @Test
        public void testBrokerFencingDoesNotTriggerUncleanElectionForPendingSwitchPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Shrink ISR to just [0] by fencing brokers 1 and 2, then unfence them
            // so they are replicas but not in ISR.
            ctx.fenceBrokers(1, 2);
            ctx.unfenceBrokers(1, 2);
            PartitionRegistration partitionBefore = ctx.replicationControl.getPartition(fooId, 0);
            assertEquals(0, partitionBefore.leader);
            assertEquals(1, partitionBefore.isr.length, "ISR should be shrunk to just the leader");

            // Mark the partition as switch pending
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);

            // Fence the leader (broker 0) — brokers 1, 2 are unfenced replicas (non-ISR).
            // With unclean enabled but pending switch, should NOT do unclean election.
            ctx.fenceBrokers(0);
            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);

            // Partition should be leaderless, not unclean-elected
            assertFalse(partition.hasLeader(),
                "Expected no unclean election for partition with pending switch");
        }

        @Test
        public void testLegacyAlterConfigsRejectsImplicitDisklessEnableDeletion() {
            // Legacy AlterConfigs replaces the entire config map. If a topic has
            // diskless.enable=false and the request omits it, the override would be deleted,
            // switching to diskless via broker default. This must be rejected like an
            // incremental DELETE of diskless.enable — a switch must be an explicit diskless.enable=true.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            assertEquals("false", ctx.configurationControl.currentTopicConfig("foo").get(DISKLESS_ENABLE_CONFIG));

            // Legacy AlterConfigs with only retention.ms (omits diskless.enable).
            // Since this would delete diskless.enable=false, it must be rejected.
            Map<ConfigResource, Map<String, String>> newConfigs =
                Map.of(resource, Map.of("retention.ms", "86400000"));
            ControllerResult<Map<ConfigResource, ApiError>> legacyResult =
                ctx.configurationControl.legacyAlterConfigs(newConfigs, false, false,
                    r -> ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(
                        r, newConfigs));

            assertEquals(Errors.INVALID_CONFIG, legacyResult.response().get(resource).error(),
                "Legacy AlterConfigs should reject implicit diskless.enable deletion");
            assertTrue(legacyResult.response().get(resource).message().contains("not allowed to delete"),
                "Expected delete rejection in: " + legacyResult.response().get(resource).message());
            assertTrue(legacyResult.records().isEmpty(),
                "Rejected legacy AlterConfigs must not emit config records");

            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStartedForLegacyAlterConfigs(
                    newConfigs, legacyResult.response());
            assertTrue(switchRecords.isEmpty(),
                "Rejected implicit diskless deletion must not emit switch-pending records");
        }

        @Test
        public void testLegacyAlterConfigsRejectsExplicitDisklessEnableNullDeletion() {
            // The legacy AlterConfigs wire format allows null values (AlterConfigsRequest.json
            // nullableVersions: "0+"). An explicit diskless.enable=null lands in
            // recordsExplicitlyAltered and must be rejected, same as an implicit omission.
            // Without this guard, the deletion would silently remove the diskless.enable override;
            // with defaultDisklessEnable=true the controller would treat the topic as diskless
            // without RS injection or switch-pending markers.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            assertEquals("false", ctx.configurationControl.currentTopicConfig("foo").get(DISKLESS_ENABLE_CONFIG));

            // Legacy AlterConfigs with diskless.enable=null (explicit null, not omission).
            Map<String, String> explicitNull = new HashMap<>();
            explicitNull.put(DISKLESS_ENABLE_CONFIG, null);
            explicitNull.put("retention.ms", "86400000");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, explicitNull);
            ControllerResult<Map<ConfigResource, ApiError>> legacyResult =
                ctx.configurationControl.legacyAlterConfigs(newConfigs, false, false,
                    r -> ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(
                        r, newConfigs));

            assertEquals(Errors.INVALID_CONFIG, legacyResult.response().get(resource).error(),
                "Legacy AlterConfigs should reject explicit diskless.enable=null");
            assertTrue(legacyResult.response().get(resource).message().contains("not allowed to delete"),
                "Expected delete rejection in: " + legacyResult.response().get(resource).message());
            assertTrue(legacyResult.records().isEmpty(),
                "Rejected request must not emit config records");

            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStartedForLegacyAlterConfigs(
                    newConfigs, legacyResult.response());
            assertTrue(switchRecords.isEmpty(),
                "Rejected explicit null diskless deletion must not emit switch-pending records");
        }

        @Test
        public void testElectLeadersRejectsUncleanElectionForPendingSwitchPartition() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();

            // Shrink ISR to just [0] by fencing brokers 1 and 2, then unfence them
            ctx.fenceBrokers(1, 2);
            ctx.unfenceBrokers(1, 2);
            PartitionRegistration partitionBefore = ctx.replicationControl.getPartition(fooId, 0);
            assertEquals(0, partitionBefore.leader);
            assertEquals(1, partitionBefore.isr.length);

            // Mark the partition as switch pending
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);

            // Fence the leader to make partition leaderless
            ctx.fenceBrokers(0);
            PartitionRegistration partitionAfterFence = ctx.replicationControl.getPartition(fooId, 0);
            assertFalse(partitionAfterFence.hasLeader());

            // Attempt explicit unclean election via electLeaders API — should be rejected
            ElectLeadersRequestData request = new ElectLeadersRequestData()
                .setElectionType(ElectionType.UNCLEAN.value);
            request.topicPartitions().add(new TopicPartitions()
                .setTopic("foo")
                .setPartitions(List.of(0)));

            ControllerResult<ElectLeadersResponseData> result =
                ctx.replicationControl.electLeaders(request);

            assertEquals(0, result.records().size(),
                "Expected no election records for partition with pending switch");

            ReplicaElectionResult topicResult = result.response().replicaElectionResults().get(0);
            assertEquals("foo", topicResult.topic());
            PartitionResult partitionResult = topicResult.partitionResult().get(0);
            assertEquals(0, partitionResult.partitionId());
            assertEquals(Errors.INVALID_REQUEST.code(), partitionResult.errorCode());
            assertTrue(partitionResult.errorMessage().contains("classic prefix is not in remote storage yet"),
                "Expected local classic prefix message in: " + partitionResult.errorMessage());
        }

        private ReplicationControlTestContext switchedTopicTestContext() {
            return new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
        }

        // Partition 0 of the returned topic has replicas [0, 1, 2], leader 0, ISR [0], and a committed seal.
        // The ISR shrinks before the seal commits, because a phase-2 unfence would add 1 and 2 back.
        private Uuid createSwitchedTopicWithLeaderOnlyIsr(
            ReplicationControlTestContext ctx,
            boolean classicPrefixInRemoteStorage
        ) {
            Uuid topicId = createSwitchingTestTopic(ctx);
            ctx.fenceBrokers(1, 2);
            ctx.unfenceBrokers(1, 2);
            PartitionChangeRecord sealRecord = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0);
            sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
            if (classicPrefixInRemoteStorage) {
                sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
            }
            ctx.replay(List.of(new ApiMessageAndVersion(sealRecord, (short) 0)));

            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(0, partition.leader);
            assertArrayEquals(new int[] {0}, partition.isr);
            assertEquals(classicPrefixInRemoteStorage, partition.classicPrefixInRemoteStorage);
            return topicId;
        }

        // The topic-level validation doesn't cover the cluster default, so an operator can still
        // enable unclean leader election for a switching topic this way.
        private void enableUncleanLeaderElectionForCluster(ReplicationControlTestContext ctx) {
            ctx.replay(List.of(new ApiMessageAndVersion(new ConfigRecord()
                .setResourceType(ConfigResource.Type.BROKER.id())
                .setResourceName("")
                .setName(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG)
                .setValue("true"), (short) 0)));
            assertTrue(ctx.configurationControl.uncleanLeaderElectionEnabledForTopic("foo"));
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testBrokerFencingSkipsUncleanElectionUntilClassicPrefixIsInRemoteStorage(
            boolean classicPrefixInRemoteStorage
        ) {
            ReplicationControlTestContext ctx = switchedTopicTestContext();
            Uuid fooId = createSwitchedTopicWithLeaderOnlyIsr(ctx, classicPrefixInRemoteStorage);
            enableUncleanLeaderElectionForCluster(ctx);

            ctx.fenceBrokers(0);

            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            if (classicPrefixInRemoteStorage) {
                assertEquals(1, partition.leader, "Phase 2 should elect an unclean leader: " + partition);
                assertArrayEquals(new int[] {1}, partition.isr);
            } else {
                assertFalse(partition.hasLeader(), "Phase 1 should skip the unclean election: " + partition);
                assertArrayEquals(new int[] {0}, partition.isr);
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testLeaderlessPartitionSkipsUncleanElectionUntilClassicPrefixIsInRemoteStorage(
            boolean classicPrefixInRemoteStorage
        ) {
            ReplicationControlTestContext ctx = switchedTopicTestContext();
            Uuid fooId = createSwitchedTopicWithLeaderOnlyIsr(ctx, classicPrefixInRemoteStorage);
            ctx.fenceBrokers(0);
            assertFalse(ctx.replicationControl.getPartition(fooId, 0).hasLeader());
            enableUncleanLeaderElectionForCluster(ctx);

            List<ApiMessageAndVersion> records = new ArrayList<>();
            ctx.replicationControl.maybeTriggerUncleanLeaderElectionForLeaderlessPartitions(
                records, Integer.MAX_VALUE);

            if (classicPrefixInRemoteStorage) {
                assertEquals(1, records.size());
                ctx.replay(records);
                assertEquals(1, ctx.replicationControl.getPartition(fooId, 0).leader);
            } else {
                assertEquals(List.of(), records);
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testElectLeadersRejectsUncleanElectionUntilClassicPrefixIsInRemoteStorage(
            boolean classicPrefixInRemoteStorage
        ) {
            ReplicationControlTestContext ctx = switchedTopicTestContext();
            Uuid fooId = createSwitchedTopicWithLeaderOnlyIsr(ctx, classicPrefixInRemoteStorage);
            ctx.fenceBrokers(0);
            assertFalse(ctx.replicationControl.getPartition(fooId, 0).hasLeader());

            ElectLeadersRequestData request = new ElectLeadersRequestData()
                .setElectionType(ElectionType.UNCLEAN.value);
            request.topicPartitions().add(new TopicPartitions()
                .setTopic("foo")
                .setPartitions(List.of(0)));
            ControllerResult<ElectLeadersResponseData> result = ctx.replicationControl.electLeaders(request);

            PartitionResult partitionResult =
                result.response().replicaElectionResults().get(0).partitionResult().get(0);
            if (classicPrefixInRemoteStorage) {
                assertEquals(NONE.code(), partitionResult.errorCode());
                assertEquals(1, result.records().size());
            } else {
                assertEquals(INVALID_REQUEST.code(), partitionResult.errorCode());
                assertEquals("Cannot perform unclean leader election for partition foo-0 because it is " +
                    "switching to diskless and its classic prefix is not in remote storage yet.",
                    partitionResult.errorMessage());
                assertEquals(List.of(), result.records());
            }
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testUncleanLeaderElectionRejectedUntilClassicPrefixIsInRemoteStorage(
            boolean classicPrefixInRemoteStorage
        ) {
            ReplicationControlTestContext ctx = switchedTopicTestContext();
            createSwitchedTopicWithLeaderOnlyIsr(ctx, classicPrefixInRemoteStorage);
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true",
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"));

            ApiError incrementalError =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);
            ApiError legacyError =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            ApiError expected = classicPrefixInRemoteStorage
                ? ApiError.NONE
                : new ApiError(Errors.INVALID_CONFIG, "Cannot enable unclean leader election for topic foo: " +
                    "topic is switching to diskless and its classic prefix is not in remote storage yet.");
            assertEquals(expected, incrementalError);
            assertEquals(expected, legacyError);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testCancelReassignmentRejectsUncleanRevertUntilClassicPrefixIsInRemoteStorage(
            boolean classicPrefixInRemoteStorage
        ) {
            ReplicationControlTestContext ctx = switchedTopicTestContext();
            ctx.registerBrokers(3, 4, 5);
            ctx.unfenceBrokers(3, 4, 5);
            Uuid fooId = createSwitchedTopicWithLeaderOnlyIsr(ctx, classicPrefixInRemoteStorage);
            // Reassignment [0, 1, 2] -> [3, 4, 5] in flight, where only adding replica 3 is in the ISR.
            // Reverting it puts original replica 0 in the ISR, which is an unclean leader election.
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(fooId)
                .setPartitionId(0)
                .setReplicas(List.of(3, 4, 5, 0, 1, 2))
                .setDirectories(Collections.nCopies(6, DirectoryId.UNASSIGNED))
                .setIsr(List.of(3))
                .setLeader(3)
                .setRemovingReplicas(List.of(0, 1, 2))
                .setAddingReplicas(List.of(3, 4, 5)), (short) 1)));
            enableUncleanLeaderElectionForCluster(ctx);

            ControllerResult<AlterPartitionReassignmentsResponseData> result =
                ctx.replicationControl.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName("foo").setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(null))))));

            ReassignablePartitionResponse response = result.response().responses().get(0).partitions().get(0);
            if (classicPrefixInRemoteStorage) {
                assertEquals(NONE.code(), response.errorCode());
                ctx.replay(result.records());
                PartitionRegistration reverted = ctx.replicationControl.getPartition(fooId, 0);
                assertEquals(List.of(0, 1, 2), Replicas.toList(reverted.replicas));
                assertArrayEquals(new int[] {0}, reverted.isr);
            } else {
                assertEquals(INVALID_REPLICA_ASSIGNMENT.code(), response.errorCode());
                assertEquals("Unable to revert partition assignment for foo:0 because it would require an " +
                    "unclean leader election, and the partition is switching to diskless and its classic " +
                    "prefix is not in remote storage yet.", response.errorMessage());
                assertEquals(List.of(), result.records());
            }
        }

        @Test
        public void testSwitchRejectedWhenUncleanLeaderElectionAlreadyEnabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testSwitchRejectedWhenUncleanLeaderElectionBeingEnabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testSwitchRejectedWhenUncleanLeaderElectionOverrideDeleted() {
            // Topic has unclean=false override, but cluster default is true.
            // Deleting the override would revert to the cluster default — must reject.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(
                    DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true"),
                    TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, null)));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testSwitchAllowedWhenUncleanLeaderElectionDisabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(ApiError.NONE, error);
        }

        @Test
        public void testUncleanLeaderElectionDeleteRejectedWhenPendingSwitch() {
            // Topic has unclean=false override, cluster default is true.
            // The topic already has a pending classic-to-diskless switch.
            // An incremental DELETE of the override would revert to true.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0);

            // Put the topic in pending-switch state
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);

            // Now attempt an incremental DELETE of the unclean override
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, "")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testUncleanLeaderElectionSetRejectedWhenPendingSwitch() {
            // Topic has a pending classic-to-diskless switch.
            // An incremental SET of unclean=true should be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            // Put the topic in pending-switch state
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);

            // Now attempt to SET unclean=true
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testUncleanLeaderElectionDeleteRejectedWhenAlreadyDisklessButPendingSwitch() {
            // Topic is already diskless (config says diskless.enable=true) but the switch
            // is still pending (classicToDisklessStartOffset == PENDING).
            // Deleting the unclean=false override should still be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0).topicId();

            // Mark the topic as diskless and simulate pending switch
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(fooId)
                .setPartitionId(0);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));

            // Now attempt an incremental DELETE of the unclean override
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, "")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testIncrementalDeleteDisklessEnableRejectedWhenUnderReplicated() {
            // Simulates removal of a diskless.enable=false override when the broker
            // default is true. Note: ConfigurationControlManager rejects DELETE for
            // diskless.enable before this validator runs, so this exercises the
            // validator in isolation for defense-in-depth.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0).topicId();

            // Make the partition under-replicated
            ctx.fenceBrokers(2);
            PartitionRegistration partition = ctx.replicationControl.getPartition(fooId, 0);
            assertTrue(partition.isr.length < partition.replicas.length);

            // Removing diskless.enable override reverts to broker default (true),
            // triggering a switch — rejected because partition is under-replicated
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.DELETE, "")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertTrue(error.message().contains("under-replicated"),
                "Expected 'under-replicated' in: " + error.message());
        }

        @Test
        public void testLegacySwitchRejectedWhenUncleanLeaderElectionExplicitlyEnabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true",
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testLegacySwitchRejectedWhenUncleanLeaderElectionEnabledFromDefaults() {
            // Topic has unclean=false override, cluster default is true.
            // Legacy alter omits the key — override is removed, effective value reverts to true.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false",
                    TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            // Legacy alter with only diskless.enable=true — unclean override is removed.
            // Since the broker default enables unclean leader election, it should be rejected.
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testLegacySwitchRejectedWhenAlreadyDisklessButPendingSwitch() {
            // Topic is already diskless but the switch is still pending.
            // Legacy alter with unclean=true should be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0).topicId();

            // Mark the topic as diskless and simulate pending switch
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(fooId)
                .setPartitionId(0);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));

            // Legacy alter that sets diskless.enable=true and omits the unclean override
            // — effective unclean reverts to cluster default (true).
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testLegacyUncleanOnlyRejectedWhenPendingSwitch() {
            // Topic is already diskless with a pending switch.
            // Legacy alter sends only unclean=true (omits diskless.enable).
            // Since legacy is a full replacement, omitting diskless.enable
            // means it will be deleted — but the pending-switch guard should
            // still reject enabling unclean.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0).topicId();

            // Switch the topic to diskless and mark as pending
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(fooId)
                .setPartitionId(0);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));

            // Legacy alter that only sets unclean=true, omitting diskless.enable entirely.
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testLegacyUncleanSetRejectedWhenPendingSwitch() {
            // Topic has a pending classic-to-diskless switch.
            // Legacy alter with diskless.enable=true and unclean=true should be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            // Put the topic in pending-switch state
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> disklessChanges = Map.of(
                resource, Map.of(DISKLESS_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
            List<ApiMessageAndVersion> switchRecords =
                ctx.replicationControl.markClassicToDisklessSwitchStarted(
                    disklessChanges, Map.of(resource, ApiError.NONE));
            ctx.replay(switchRecords);
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");

            // Legacy alter with both diskless=true and unclean=true
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true",
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testLegacyNullValueTreatedAsDeletion() {
            // Legacy AlterConfigs can send null values meaning "delete this override".
            // A null unclean.leader.election.enable with a cluster default of true
            // should be treated as deletion — effective unclean reverts to true.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            // null value for unclean means "delete override" → reverts to cluster default (true)
            HashMap<String, String> configs = new HashMap<>();
            configs.put(DISKLESS_ENABLE_CONFIG, "true");
            configs.put(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, null);
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, configs);

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot switch topic foo to diskless: " +
                "unclean leader election must be disabled.", error.message());
        }

        @Test
        public void testUncleanAllowedOnFullyDisklessTopic() {
            // Topic is fully diskless (switch completed, no pending partitions).
            // Enabling unclean should be allowed. An out-of-sync replica can
            // discover state from there.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

            // Make the topic fully diskless (no pending switch)
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
                resource, Map.of(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG,
                    new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPrecondition(resource, configChanges);

            assertEquals(ApiError.NONE, error);
        }

        @Test
        public void testLegacyOmittingBothConfigsRejectedWhenPendingSwitchAndUncleanDefault() {
            // Topic has overrides: diskless.enable=true, unclean=false.
            // Cluster default for unclean is true.
            // The topic has a pending switch.
            // Legacy alter omits both configs — this deletes both overrides,
            // reverting unclean to the true default. Should be rejected.
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setStaticConfig(TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "true")
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid fooId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false",
                    TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"), (short) 0).topicId();

            // Switch the topic to diskless and mark as pending
            ctx.alterTopicConfig("foo", DISKLESS_ENABLE_CONFIG, "true");
            PartitionChangeRecord switchPendingRecord = new PartitionChangeRecord()
                .setTopicId(fooId)
                .setPartitionId(0);
            switchPendingRecord.unknownTaggedFields().add(
                InitDisklessLogFields.encodeClassicToDisklessStartOffset(
                    PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING));
            ctx.replay(List.of(new ApiMessageAndVersion(switchPendingRecord, (short) 0)));

            // Legacy alter with empty config map — deletes all topic overrides
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of());

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(Errors.INVALID_CONFIG, error.error());
            assertEquals("Cannot enable unclean leader election for topic foo" +
                ": topic is switching to diskless and its classic prefix is not in remote storage yet.",
                error.message());
        }

        @Test
        public void testLegacySwitchAllowedWhenUncleanLeaderElectionDisabled() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDefaultDisklessEnable(true)
                .build();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
                Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0);

            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
            Map<ConfigResource, Map<String, String>> newConfigs = Map.of(resource, Map.of(
                DISKLESS_ENABLE_CONFIG, "true"));

            ApiError error =
                ctx.replicationControl.validateClassicToDisklessSwitchPreconditionForLegacy(resource, newConfigs);

            assertEquals(ApiError.NONE, error);
        }

    }

    @Nested
    class SetClassicPrefixInRemoteStorageTests {
        private static final long SEAL = 100L;
        private static final int LAST_CLASSIC_LEADER_EPOCH = 0;

        private void commitSeal(ReplicationControlTestContext ctx, Uuid topicId, int partitionId, long seal) {
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, partitionId);
            PartitionChangeRecord sealRecord = new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(partitionId);
            sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(seal));
            sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(partition.leaderEpoch));
            sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeInitialDisklessLeaderEpoch(partition.leaderEpoch));
            ctx.replay(List.of(new ApiMessageAndVersion(sealRecord, (short) 0)));
        }

        private Uuid createSealedTopic(ReplicationControlTestContext ctx) {
            Uuid topicId = createSwitchingTestTopic(ctx);
            commitSeal(ctx, topicId, 0, SEAL);
            return topicId;
        }

        private SetClassicPrefixInRemoteStorageRequestData.TopicData topicData(
            Uuid topicId,
            int partitionId,
            long seal,
            int leaderEpoch
        ) {
            SetClassicPrefixInRemoteStorageRequestData.TopicData topicData =
                new SetClassicPrefixInRemoteStorageRequestData.TopicData().setTopicId(topicId);
            topicData.partitions().add(new SetClassicPrefixInRemoteStorageRequestData.PartitionData()
                .setPartitionId(partitionId)
                .setClassicToDisklessStartOffset(seal)
                .setLeaderEpoch(leaderEpoch)
                .setLastClassicLeaderEpoch(LAST_CLASSIC_LEADER_EPOCH));
            return topicData;
        }

        private SetClassicPrefixInRemoteStorageRequestData request(
            int brokerId,
            Uuid topicId,
            int partitionId,
            long seal,
            int leaderEpoch
        ) {
            SetClassicPrefixInRemoteStorageRequestData request = new SetClassicPrefixInRemoteStorageRequestData()
                .setBrokerId(brokerId)
                .setBrokerEpoch(defaultBrokerEpoch(brokerId));
            request.topics().add(topicData(topicId, partitionId, seal, leaderEpoch));
            return request;
        }

        private ControllerResult<SetClassicPrefixInRemoteStorageResponseData> send(
            ReplicationControlTestContext ctx,
            SetClassicPrefixInRemoteStorageRequestData request
        ) {
            return ctx.replicationControl.setClassicPrefixInRemoteStorage(
                anonymousContextFor(ApiKeys.ALTER_PARTITION), request);
        }

        private short errorCode(ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result) {
            return result.response().topics().get(0).partitions().get(0).errorCode();
        }

        private void assertRejected(ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result, Errors error) {
            assertEquals(0, result.records().size());
            assertEquals(error.code(), errorCode(result));
        }

        private void assertIsrAndElrDisjoint(PartitionRegistration partition) {
            for (int replica : partition.isr) {
                assertFalse(Replicas.contains(partition.elr, replica),
                    "Replica " + replica + " is in both ISR and ELR: " + partition);
            }
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageSuccess() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));

            assertEquals(NONE.code(), errorCode(result));
            assertEquals(1, result.records().size());
            assertInstanceOf(PartitionChangeRecord.class, result.records().get(0).message());
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertTrue(after.classicPrefixInRemoteStorage);
            assertEquals(SEAL, after.classicToDisklessStartOffset);
            assertEquals(before.leader, after.leader);
            assertEquals(before.leaderEpoch + 1, after.leaderEpoch);
            assertEquals(after.leaderEpoch, after.disklessLeaderEpoch);
            // Phase 2 keeps the diskless leader epoch of the seal commit.
            assertEquals(before.leaderEpoch, after.initialDisklessLeaderEpoch);
            assertEquals(LAST_CLASSIC_LEADER_EPOCH, after.lastClassicLeaderEpoch);
            assertIsrAndElrDisjoint(after);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageRetryAfterCommitSucceedsWithoutRecord() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            SetClassicPrefixInRemoteStorageRequestData request =
                request(before.leader, topicId, 0, SEAL, before.leaderEpoch);
            ctx.replay(send(ctx, request).records());

            // The retry carries the leader epoch from before the commit.
            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> retry = send(ctx, request);

            assertRejected(retry, NONE);
            assertEquals(before.leaderEpoch + 1, ctx.replicationControl.getPartition(topicId, 0).leaderEpoch);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageDifferentSealAfterCommitRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            ctx.replay(send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch)).records());
            PartitionRegistration committed = ctx.replicationControl.getPartition(topicId, 0);

            assertRejected(send(ctx, request(committed.leader, topicId, 0, SEAL + 1, committed.leaderEpoch)),
                INVALID_REQUEST);
            assertEquals(committed, ctx.replicationControl.getPartition(topicId, 0));
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageSealMismatchRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);

            assertRejected(send(ctx, request(partition.leader, topicId, 0, SEAL - 1, partition.leaderEpoch)),
                INVALID_REQUEST);
        }

        @ParameterizedTest
        @ValueSource(booleans = {false, true})
        public void testSetClassicPrefixInRemoteStorageLastClassicLeaderEpochOutOfRangeRejected(boolean aboveLeaderEpoch) {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            int lastClassicLeaderEpoch = aboveLeaderEpoch
                ? partition.leaderEpoch + 1
                : PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH - 1;
            SetClassicPrefixInRemoteStorageRequestData request =
                request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch);
            request.topics().get(0).partitions().get(0).setLastClassicLeaderEpoch(lastClassicLeaderEpoch);

            assertRejected(send(ctx, request), INVALID_REQUEST);
            assertEquals(partition, ctx.replicationControl.getPartition(topicId, 0));
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageWithoutLastClassicLeaderEpoch() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            SetClassicPrefixInRemoteStorageRequestData request =
                request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch);
            request.topics().get(0).partitions().get(0)
                .setLastClassicLeaderEpoch(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result = send(ctx, request);
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertTrue(after.classicPrefixInRemoteStorage);
            assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH, after.lastClassicLeaderEpoch);
        }

        @Test
        public void testSetClassicPrefixInRemoteStoragePendingSealRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSwitchingTestTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, partition.classicToDisklessStartOffset);

            assertRejected(send(ctx, request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch)),
                INVALID_REQUEST);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageNoSealRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            ctx.registerBrokers(0, 1, 2);
            ctx.unfenceBrokers(0, 1, 2);
            Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}}).topicId();
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, partition.classicToDisklessStartOffset);

            assertRejected(send(ctx, request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch)),
                INVALID_REQUEST);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageHigherLeaderEpoch() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);

            assertRejected(send(ctx, request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch + 1)),
                NOT_CONTROLLER);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageLowerLeaderEpoch() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);

            assertRejected(send(ctx, request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch - 1)),
                FENCED_LEADER_EPOCH);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageNotLeader() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            int notLeader = partition.leader == 0 ? 1 : 0;

            assertRejected(send(ctx, request(notLeader, topicId, 0, SEAL, partition.leaderEpoch)),
                INVALID_REQUEST);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageFencedLeaderRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

            ctx.fenceBrokers(before.leader);
            PartitionRegistration fenced = ctx.replicationControl.getPartition(topicId, 0);
            assertNotEquals(before.leader, fenced.leader);
            assertTrue(fenced.leaderEpoch > before.leaderEpoch);

            assertRejected(send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch)),
                FENCED_LEADER_EPOCH);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageLeaderInControlledShutdownRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

            List<ApiMessageAndVersion> shutdownRecords = new ArrayList<>();
            ctx.replicationControl.handleBrokerInControlledShutdown(
                before.leader, defaultBrokerEpoch(before.leader), shutdownRecords);
            ctx.replay(shutdownRecords);
            PartitionRegistration moved = ctx.replicationControl.getPartition(topicId, 0);
            assertNotEquals(before.leader, moved.leader);
            assertTrue(moved.leaderEpoch > before.leaderEpoch);

            assertRejected(send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch)),
                FENCED_LEADER_EPOCH);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageLeaderlessPartitionRejected() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

            ctx.fenceBrokers(0, 1, 2);
            PartitionRegistration leaderless = ctx.replicationControl.getPartition(topicId, 0);
            assertFalse(leaderless.hasLeader());

            assertRejected(send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch)),
                FENCED_LEADER_EPOCH);
            assertRejected(send(ctx, request(before.leader, topicId, 0, SEAL, leaderless.leaderEpoch)),
                INVALID_REQUEST);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageAddsActiveReplicasToIsr() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            ctx.fenceBrokers(2);
            ctx.unfenceBrokers(2);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            assertFalse(Replicas.contains(before.isr, 2), "Expected broker 2 out of the ISR: " + before);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(Set.of(0, 1, 2), new HashSet<>(Replicas.toList(after.isr)));
            assertIsrAndElrDisjoint(after);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageKeepsInactiveReplicasOutOfIsr() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            ctx.fenceBrokers(2);
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertFalse(Replicas.contains(after.isr, 2), "Expected fenced broker 2 out of the ISR: " + after);
            assertIsrAndElrDisjoint(after);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageCompletesReassignmentAndElectsNewLeader() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            ctx.registerBrokers(3);
            ctx.unfenceBrokers(3);
            Uuid topicId = createSealedTopic(ctx);
            // A switching topic takes the diskless reassignment path, which completes at once.
            // Replay the in-flight state that the classic reassignment path produces: 0 -> 3.
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0)
                .setReplicas(List.of(1, 2, 3, 0))
                .setDirectories(List.of(DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED,
                    DirectoryId.UNASSIGNED, DirectoryId.UNASSIGNED))
                .setRemovingReplicas(List.of(0))
                .setAddingReplicas(List.of(3)), (short) 1)));
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            assertArrayEquals(new int[] {0}, before.removingReplicas, "Expected a reassignment in flight: " + before);
            assertEquals(0, before.leader);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(1, 2, 3), Replicas.toList(after.replicas));
            assertEquals(0, after.removingReplicas.length);
            assertEquals(0, after.addingReplicas.length);
            assertTrue(Replicas.contains(after.replicas, after.leader), "Expected a new leader: " + after);
            assertEquals(before.leaderEpoch + 1, after.leaderEpoch);
            assertEquals(after.leaderEpoch, after.disklessLeaderEpoch);
            assertTrue(after.classicPrefixInRemoteStorage);
            assertIsrAndElrDisjoint(after);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageElectsLeaderWithLostDirectoryWhenCompletingReassignment() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            ctx.registerBrokers(3);
            ctx.unfenceBrokers(3);
            Uuid topicId = createSealedTopic(ctx);
            // Phase-1 reassignment 0 -> 3 in flight. Every replica that stays has a lost directory,
            // which a phase-1 election rejects but a phase-2 election accepts.
            ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
                .setTopicId(topicId)
                .setPartitionId(0)
                .setReplicas(List.of(1, 2, 3, 0))
                .setDirectories(List.of(DirectoryId.LOST, DirectoryId.LOST, DirectoryId.LOST,
                    DirectoryId.UNASSIGNED))
                .setRemovingReplicas(List.of(0))
                .setAddingReplicas(List.of(3)), (short) 1)));
            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(0, before.leader);

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(1, 2, 3), Replicas.toList(after.replicas));
            assertTrue(after.hasLeader(), "The flag commit must elect a leader among the target replicas: " + after);
            assertTrue(Replicas.contains(after.replicas, after.leader));
            assertTrue(after.classicPrefixInRemoteStorage);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageInFlightReassignmentCompletesOnLaterPhase2Unfence() {
            ReplicationControlTestContext ctx = new ReplicationControlTestContext.Builder()
                .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
                .setDisklessStorageSystemEnabled(true)
                .setDisklessManagedReplicasEnabled(true)
                .build();
            ctx.registerBrokers(3);
            ctx.unfenceBrokers(3);
            Uuid topicId = createSealedTopic(ctx);

            // Stage a reassignment 0 -> 3 in phase 1, then fence adding broker 3 before the flag commits.
            ControllerResult<AlterPartitionReassignmentsResponseData> alterResult =
                ctx.replicationControl.alterPartitionReassignments(
                    new AlterPartitionReassignmentsRequestData().setTopics(List.of(
                        new ReassignableTopic().setName("foo").setPartitions(List.of(
                            new ReassignablePartition().setPartitionIndex(0)
                                .setReplicas(List.of(1, 2, 3)))))));
            ctx.replay(alterResult.records());
            ctx.fenceBrokers(3);

            PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result =
                send(ctx, request(before.leader, topicId, 0, SEAL, before.leaderEpoch));
            assertEquals(NONE.code(), errorCode(result));
            ctx.replay(result.records());

            // Because broker 3 was fenced at flag commit time, the reassignment remains in flight.
            PartitionRegistration afterFlag = ctx.replicationControl.getPartition(topicId, 0);
            assertTrue(afterFlag.classicPrefixInRemoteStorage);
            assertArrayEquals(new int[] {3}, afterFlag.addingReplicas);
            assertArrayEquals(new int[] {0}, afterFlag.removingReplicas);

            // Unfencing broker 3 in phase 2 expands ISR and completes the staged reassignment.
            ctx.unfenceBrokers(3);
            PartitionRegistration afterUnfence = ctx.replicationControl.getPartition(topicId, 0);
            assertEquals(List.of(1, 2, 3), Replicas.toList(afterUnfence.replicas));
            assertEquals(0, afterUnfence.addingReplicas.length);
            assertEquals(0, afterUnfence.removingReplicas.length);
            assertTrue(Replicas.contains(afterUnfence.isr, 3));
            assertFalse(Replicas.contains(afterUnfence.replicas, 0));
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageOneBadPartitionDoesNotFailOthers() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid fooId = createSealedTopic(ctx);
            Uuid barId = ctx.createTestTopic("bar", new int[][] {new int[] {0, 1, 2}}).topicId();
            PartitionRegistration foo = ctx.replicationControl.getPartition(fooId, 0);
            PartitionRegistration bar = ctx.replicationControl.getPartition(barId, 0);
            SetClassicPrefixInRemoteStorageRequestData request = request(foo.leader, fooId, 0, SEAL, foo.leaderEpoch);
            request.topics().add(topicData(barId, 0, SEAL, bar.leaderEpoch));

            ControllerResult<SetClassicPrefixInRemoteStorageResponseData> result = send(ctx, request);

            assertEquals(1, result.records().size());
            assertEquals(fooId, ((PartitionChangeRecord) result.records().get(0).message()).topicId());
            assertEquals(2, result.response().topics().size());
            assertEquals(fooId, result.response().topics().get(0).topicId());
            assertEquals(NONE.code(), result.response().topics().get(0).partitions().get(0).errorCode());
            assertEquals(barId, result.response().topics().get(1).topicId());
            assertEquals(INVALID_REQUEST.code(), result.response().topics().get(1).partitions().get(0).errorCode());
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageUnknownTopicId() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            createSealedTopic(ctx);

            assertRejected(send(ctx, request(0, Uuid.randomUuid(), 0, SEAL, 0)), UNKNOWN_TOPIC_ID);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageUnknownPartition() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);

            assertRejected(send(ctx, request(0, topicId, 99, SEAL, 0)), UNKNOWN_TOPIC_OR_PARTITION);
        }

        @Test
        public void testSetClassicPrefixInRemoteStorageStaleBrokerEpoch() {
            ReplicationControlTestContext ctx = disklessSwitchTestContext();
            Uuid topicId = createSealedTopic(ctx);
            PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
            SetClassicPrefixInRemoteStorageRequestData request =
                request(partition.leader, topicId, 0, SEAL, partition.leaderEpoch)
                    .setBrokerEpoch(defaultBrokerEpoch(partition.leader) - 1);

            assertThrows(StaleBrokerEpochException.class, () -> send(ctx, request));
        }
    }

    @Test
    public void testAlterDisklessSwitchBumpsLeaderEpoch() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ReplicationControlManager replicationControl = ctx.replicationControl;
        Uuid topicId = createSwitchingTestTopic(ctx);
        int leaderEpochBefore = replicationControl.getPartition(topicId, 0).leaderEpoch;

        ControllerResult<AlterDisklessSwitchResponseData> result = replicationControl.alterDisklessSwitch(
            rearmRequest("foo", 0));
        assertEquals((short) 0, result.response().errorCode());
        ctx.replay(result.records());

        PartitionRegistration partition = replicationControl.getPartition(topicId, 0);
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, partition.classicToDisklessStartOffset);
        // Re-arming bumps the leader epoch to force the broker to seal again.
        assertEquals(leaderEpochBefore + 1, partition.leaderEpoch);
    }

    @Test
    public void testAlterDisklessSwitchRecordSurvivesSerialization() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        createSwitchingTestTopic(ctx);

        PartitionChangeRecord record = (PartitionChangeRecord) ctx.replicationControl
            .alterDisklessSwitch(rearmRequest("foo", 0)).records().get(0).message();
        PartitionChangeRecord roundTripped = new PartitionChangeRecord(
            MessageUtil.toByteBufferAccessor(record, (short) 0), (short) 0);

        assertEquals(record, roundTripped);
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
            InitDisklessLogFields.decodeClassicToDisklessStartOffset(roundTripped.unknownTaggedFields()));
    }

    @Test
    public void testAlterDisklessSwitchRejectsCommittedSeal() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        PartitionChangeRecord sealRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
        sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(100L));
        ctx.replay(List.of(new ApiMessageAndVersion(sealRecord, (short) 0)));

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(rearmRequest("foo", 0)));
        assertEquals(100L, ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchRejectsClassicTopics() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ReplicationControlManager replicationControl = ctx.replicationControl;
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
        ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

        assertThrows(InvalidRequestException.class, () ->
            replicationControl.alterDisklessSwitch(rearmRequest("foo", 0)));
    }

    @Test
    public void testAlterDisklessSwitchRejectsPartitionNotInSwitch() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ReplicationControlManager replicationControl = ctx.replicationControl;
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
        // Born-diskless topic: diskless.enable=true but never part of a switch (classicToDisklessStartOffset=-1).
        CreateTopicsRequestData.CreatableTopicConfigCollection configs =
            new CreateTopicsRequestData.CreatableTopicConfigCollection();
        configs.add(new CreateTopicsRequestData.CreatableTopicConfig()
            .setName(DISKLESS_ENABLE_CONFIG).setValue("true"));
        CreateTopicsRequestData request = new CreateTopicsRequestData();
        request.topics().add(new CreatableTopic()
            .setName("foo").setNumPartitions(-1).setReplicationFactor((short) -1).setConfigs(configs));
        ctx.replay(replicationControl.createTopics(
            anonymousContextFor(ApiKeys.CREATE_TOPICS), request, Set.of("foo"), false).records());

        assertThrows(InvalidRequestException.class, () ->
            replicationControl.alterDisklessSwitch(rearmRequest("foo", 0)));
    }

    @Test
    public void testAlterDisklessSwitchRejectsUnknownTopic() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ReplicationControlManager replicationControl = ctx.replicationControl;

        assertThrows(UnknownTopicOrPartitionException.class, () ->
            replicationControl.alterDisklessSwitch(rearmRequest("nonexistent", 0)));
    }

    @Test
    public void testAlterDisklessSwitchRejectsUnknownPartition() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ReplicationControlManager replicationControl = ctx.replicationControl;
        createSwitchingTestTopic(ctx);

        assertThrows(UnknownTopicOrPartitionException.class, () ->
            replicationControl.alterDisklessSwitch(rearmRequest("foo", 5)));
    }

    @Test
    public void testAlterDisklessSwitchLowersACommittedSealInPhaseOne() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        List<InitDisklessLogFields.ProducerStateEntry> producerStates =
            List.of(new InitDisklessLogFields.ProducerStateEntry(7L, (short) 0, 0, 4, 95L, 1000L));
        commitSeal(ctx, topicId, 100L, producerStates);
        PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

        ControllerResult<AlterDisklessSwitchResponseData> result =
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, 40L));
        assertEquals((short) 0, result.response().errorCode());
        ctx.replay(result.records());

        PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(40L, after.classicToDisklessStartOffset);
        assertEquals(before.leader, after.leader);
        assertEquals(before.leaderEpoch, after.leaderEpoch);
        assertEquals(before.leaderEpoch, after.disklessLeaderEpoch);
        assertEquals(producerStates, after.disklessProducerStates);
        assertFalse(after.classicPrefixInRemoteStorage);
    }

    @Test
    public void testAlterDisklessSwitchLowerSealRecordSurvivesSerialization() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        commitSeal(ctx, topicId, 100L, List.of());

        PartitionChangeRecord record = (PartitionChangeRecord) ctx.replicationControl
            .alterDisklessSwitch(alterRequest("foo", 0, 40L)).records().get(0).message();
        PartitionChangeRecord roundTripped = new PartitionChangeRecord(
            MessageUtil.toByteBufferAccessor(record, (short) 0), (short) 0);

        assertEquals(record, roundTripped);
        assertEquals(40L, InitDisklessLogFields.decodeClassicToDisklessStartOffset(roundTripped.unknownTaggedFields()));
    }

    @ParameterizedTest
    @ValueSource(longs = {-3L, -2L, -1L, 100L, 101L})
    public void testAlterDisklessSwitchRejectsSealsThatArentLowerOnACommittedSeal(long sealOffset) {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        commitSeal(ctx, topicId, 100L, List.of());

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, sealOffset)));
        assertEquals(100L, ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
    }

    @ParameterizedTest
    @ValueSource(longs = {-3L, -1L})
    public void testAlterDisklessSwitchRejectsNegativeSealsOtherThanReArm(long sealOffset) {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, sealOffset)));
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
            ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchRejectsASealOnAPendingSwitch() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, 0L)));
        assertTrue(e.getMessage().contains("no committed seal"), e.getMessage());
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING,
            ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchRejectsALowerSealInPhaseTwo() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        commitSeal(ctx, topicId, 100L, List.of());
        PartitionChangeRecord flagRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
        flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
        ctx.replay(List.of(new ApiMessageAndVersion(flagRecord, (short) 0)));

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, 40L)));
        assertEquals(100L, ctx.replicationControl.getPartition(topicId, 0).classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchRejectsALowerSealOnClassicTopics() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
        ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}});

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 0, 0L)));
    }

    @Test
    public void testAlterDisklessSwitchRejectsALowerSealOnAnUnknownPartition() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        createSwitchingTestTopic(ctx);

        assertThrows(UnknownTopicOrPartitionException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(alterRequest("foo", 5, 0L)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testAlterDisklessSwitchElectsAReplicaOutsideTheIsrInPhaseOne(boolean leaderFenced) {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        commitSeal(ctx, topicId, 100L, List.of());
        if (leaderFenced) {
            ctx.fenceBrokers(0);
            assertFalse(ctx.replicationControl.getPartition(topicId, 0).hasLeader());
        }
        PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

        ControllerResult<AlterDisklessSwitchResponseData> result =
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 2));
        assertEquals((short) 0, result.response().errorCode());
        ctx.replay(result.records());

        PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(2, after.leader);
        assertArrayEquals(new int[] {2}, after.isr);
        assertEquals(LeaderRecoveryState.RECOVERING, after.leaderRecoveryState);
        assertEquals(before.leaderEpoch + 1, after.leaderEpoch);
        assertEquals(100L, after.classicToDisklessStartOffset);
        assertFalse(after.classicPrefixInRemoteStorage);
    }

    @Test
    public void testAlterDisklessSwitchElectsAReplicaOutsideTheIsrOnAPendingSwitch() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);

        ctx.replay(ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 1)).records());

        PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(1, after.leader);
        assertArrayEquals(new int[] {1}, after.isr);
        assertEquals(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING, after.classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchElectsAnIsrMemberWithoutResettingTheIsr() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopic(ctx);
        commitSeal(ctx, topicId, 100L, List.of());
        PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(0, before.leader);
        assertArrayEquals(new int[] {0, 1, 2}, before.isr);

        ctx.replay(ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 1)).records());

        PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(1, after.leader);
        assertArrayEquals(new int[] {0, 1, 2}, after.isr);
        assertEquals(LeaderRecoveryState.RECOVERED, after.leaderRecoveryState);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionInPhaseTwo() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        commitSeal(ctx, topicId, 100L, List.of());
        PartitionChangeRecord flagRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
        flagRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage());
        ctx.replay(List.of(new ApiMessageAndVersion(flagRecord, (short) 0)));

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 2)));
        assertTrue(e.getMessage().contains("isn't in phase 1"), e.getMessage());
        assertEquals(0, ctx.replicationControl.getPartition(topicId, 0).leader);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionOfABrokerThatIsNotAReplica() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        ctx.registerBrokers(3);
        ctx.unfenceBrokers(3);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 3)));
        assertTrue(e.getMessage().contains("isn't a replica"), e.getMessage());
        assertEquals(0, ctx.replicationControl.getPartition(topicId, 0).leader);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionOfTheCurrentLeader() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        createSwitchingTestTopicWithLeaderOnlyIsr(ctx);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 0)));
        assertTrue(e.getMessage().contains("already leads"), e.getMessage());
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionOfAFencedReplica() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        ctx.fenceBrokers(2);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 2)));
        assertTrue(e.getMessage().contains("isn't active"), e.getMessage());
        // A rejected election must not demote the current leader.
        assertEquals(0, ctx.replicationControl.getPartition(topicId, 0).leader);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionOfAReplicaWithAnOfflineLogDirectory() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        List<Uuid> directories = new ArrayList<>(List.of(ctx.replicationControl.getPartition(topicId, 0).directories));
        directories.set(2, DirectoryId.LOST);
        ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
            .setTopicId(topicId)
            .setPartitionId(0)
            .setDirectories(directories), (short) 1)));
        assertTrue(ctx.clusterControl.isActive(2));

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 2)));
        assertTrue(e.getMessage().contains("the log directory of its replica is offline"), e.getMessage());
        assertEquals(0, ctx.replicationControl.getPartition(topicId, 0).leader);

        // Broker 1 is also outside the ISR, and the log directory of its replica is online.
        ctx.replay(ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 1)).records());
        assertEquals(1, ctx.replicationControl.getPartition(topicId, 0).leader);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionOfAnAddingReplicaOutsideTheIsr() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithStagedReassignment(ctx, 0);
        PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 3)));
        assertTrue(e.getMessage().contains("a reassignment is adding it"), e.getMessage());
        assertEquals(before, ctx.replicationControl.getPartition(topicId, 0));
    }

    // Replica 0 is the removing replica, and replica 2 stays in the partition. Neither is the adding replica.
    @ParameterizedTest
    @ValueSource(ints = {0, 2})
    public void testAlterDisklessSwitchElectsAReplicaOutsideTheIsrDuringAReassignment(int electedReplica) {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithStagedReassignment(ctx, 1);

        ctx.replay(ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, electedReplica)).records());

        PartitionRegistration after = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(electedReplica, after.leader);
        assertArrayEquals(new int[] {electedReplica}, after.isr);
        // The election doesn't complete the reassignment, so the removing replica keeps its log.
        assertArrayEquals(new int[] {3, 1, 2, 0}, after.replicas);
        assertArrayEquals(new int[] {3}, after.addingReplicas);
        assertArrayEquals(new int[] {0}, after.removingReplicas);
    }

    @Test
    public void testAlterDisklessSwitchRejectsAnElectionThatWouldCompleteAReassignment() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        // The adding replica is the whole ISR, so the next partition change completes the reassignment
        // and drops removing replica 0.
        Uuid topicId = createSwitchingTestTopicWithStagedReassignment(ctx, 3);
        PartitionRegistration before = ctx.replicationControl.getPartition(topicId, 0);

        InvalidRequestException e = assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 0)));
        assertTrue(e.getMessage().contains("would complete a reassignment"), e.getMessage());
        assertEquals(before, ctx.replicationControl.getPartition(topicId, 0));
    }

    // Partition 0 of the returned topic has a committed seal and the staged reassignment [0, 1, 2] -> [3, 1, 2]:
    // replicas [3, 1, 2, 0], adding replica 3, removing replica 0. The leader is the only ISR member.
    private static Uuid createSwitchingTestTopicWithStagedReassignment(ReplicationControlTestContext ctx, int leader) {
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        commitSeal(ctx, topicId, 100L, List.of());
        ctx.registerBrokers(3);
        ctx.unfenceBrokers(3);
        ctx.replay(List.of(new ApiMessageAndVersion(new PartitionChangeRecord()
            .setTopicId(topicId)
            .setPartitionId(0)
            .setReplicas(List.of(3, 1, 2, 0))
            .setDirectories(Collections.nCopies(4, DirectoryId.UNASSIGNED))
            .setIsr(List.of(leader))
            .setLeader(leader)
            .setRemovingReplicas(List.of(0))
            .setAddingReplicas(List.of(3)), (short) 1)));
        PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(leader, partition.leader);
        assertArrayEquals(new int[] {leader}, partition.isr);
        assertFalse(partition.classicPrefixInRemoteStorage);
        return topicId;
    }

    @ParameterizedTest
    @ValueSource(longs = {-2L, 0L, 40L})
    public void testAlterDisklessSwitchRejectsAnElectionWithASealOffset(long sealOffset) {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        Uuid topicId = createSwitchingTestTopicWithLeaderOnlyIsr(ctx);
        commitSeal(ctx, topicId, 100L, List.of());

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, 2).setSealOffset(sealOffset)));
        PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(0, partition.leader);
        assertEquals(100L, partition.classicToDisklessStartOffset);
    }

    @Test
    public void testAlterDisklessSwitchRejectsANegativeLeaderId() {
        ReplicationControlTestContext ctx = disklessSwitchTestContext();
        createSwitchingTestTopicWithLeaderOnlyIsr(ctx);

        assertThrows(InvalidRequestException.class, () ->
            ctx.replicationControl.alterDisklessSwitch(electRequest("foo", 0, -2)));
    }

    // Partition 0 of the returned topic has replicas [0, 1, 2], leader 0, ISR [0], and a pending switch.
    // While the switch is pending, an unfence doesn't add 1 and 2 back to the ISR.
    private static Uuid createSwitchingTestTopicWithLeaderOnlyIsr(ReplicationControlTestContext ctx) {
        Uuid topicId = createSwitchingTestTopic(ctx);
        ctx.fenceBrokers(1, 2);
        ctx.unfenceBrokers(1, 2);
        PartitionRegistration partition = ctx.replicationControl.getPartition(topicId, 0);
        assertEquals(0, partition.leader);
        assertArrayEquals(new int[] {0}, partition.isr);
        return topicId;
    }

    private static AlterDisklessSwitchRequestData electRequest(String topic, int partition, int leaderId) {
        return new AlterDisklessSwitchRequestData()
            .setTopicName(topic)
            .setPartitionIndex(partition)
            .setSealOffset(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET)
            .setLeaderId(leaderId);
    }

    private static void commitSeal(ReplicationControlTestContext ctx, Uuid topicId, long seal,
                                   List<InitDisklessLogFields.ProducerStateEntry> producerStates) {
        PartitionChangeRecord sealRecord = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0);
        sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(seal));
        sealRecord.unknownTaggedFields().add(InitDisklessLogFields.encodeProducerStates(producerStates));
        ctx.replay(List.of(new ApiMessageAndVersion(sealRecord, (short) 0)));
    }

    private static AlterDisklessSwitchRequestData alterRequest(String topic, int partition, long sealOffset) {
        return new AlterDisklessSwitchRequestData()
            .setTopicName(topic)
            .setPartitionIndex(partition)
            .setSealOffset(sealOffset);
    }

    private static AlterDisklessSwitchRequestData rearmRequest(String topic, int partition) {
        return new AlterDisklessSwitchRequestData()
            .setTopicName(topic)
            .setPartitionIndex(partition)
            .setSealOffset(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING);
    }

    private static ReplicationControlTestContext disklessSwitchTestContext() {
        return new ReplicationControlTestContext.Builder()
            .setStaticConfig(ServerConfigs.DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, true)
            .setDisklessStorageSystemEnabled(true)
            .build();
    }

    private static Uuid createSwitchingTestTopic(ReplicationControlTestContext ctx) {
        ctx.registerBrokers(0, 1, 2);
        ctx.unfenceBrokers(0, 1, 2);
        Uuid topicId = ctx.createTestTopic("foo", new int[][] {new int[] {0, 1, 2}},
            Map.of(DISKLESS_ENABLE_CONFIG, "false"), (short) 0).topicId();

        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, "foo");
        Map<ConfigResource, Map<String, Map.Entry<AlterConfigOp.OpType, String>>> configChanges = Map.of(
            resource, Map.of(DISKLESS_ENABLE_CONFIG,
                new AbstractMap.SimpleImmutableEntry<>(AlterConfigOp.OpType.SET, "true")));
        List<ApiMessageAndVersion> switchRecords = ctx.replicationControl.markClassicToDisklessSwitchStarted(
            configChanges, Map.of(resource, ApiError.NONE));
        ctx.replay(ctx.configurationControl.incrementalAlterConfigs(configChanges, true, false).records());
        ctx.replay(switchRecords);
        return topicId;
    }
}
