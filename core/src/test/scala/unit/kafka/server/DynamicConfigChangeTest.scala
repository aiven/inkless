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

import io.aiven.inkless.config.InklessConfig
import io.aiven.inkless.control_plane.{AvailabilityGatedControlPlane, ControlPlane, ControlPlaneAvailability, ControlPlaneNotConfiguredException}
import kafka.cluster.Partition
import kafka.integration.KafkaServerTestHarness
import kafka.server.metadata.InklessMetadataView
import kafka.utils.TestUtils.random
import kafka.utils._
import org.apache.kafka.clients.CommonClientConfigs
import org.apache.kafka.clients.admin.AlterConfigOp.OpType
import org.apache.kafka.clients.admin.{Admin, AlterClientQuotasOptions, AlterConfigOp, ConfigEntry}
import org.apache.kafka.common.config.{ConfigResource, TopicConfig}
import org.apache.kafka.common.errors.{InvalidRequestException, UnknownTopicOrPartitionException}
import org.apache.kafka.common.metrics.Quota
import org.apache.kafka.common.quota.ClientQuotaAlteration.Op
import org.apache.kafka.common.quota.ClientQuotaEntity.{CLIENT_ID, IP, USER}
import org.apache.kafka.common.quota.{ClientQuotaAlteration, ClientQuotaEntity}
import org.apache.kafka.common.security.auth.KafkaPrincipal
import org.apache.kafka.common.{TopicPartition, Uuid}
import java.util.Optional
import org.apache.kafka.coordinator.group.{GroupConfig, GroupCoordinatorConfig}
import org.apache.kafka.coordinator.share.ShareCoordinatorConfig
import org.apache.kafka.metadata.{KRaftMetadataCache, MetadataCache}
import org.apache.kafka.server.config.{QuotaConfig, ServerConfigs, ServerLogConfigs}
import org.apache.kafka.server.log.remote.TopicPartitionLog
import org.apache.kafka.server.log.remote.storage.RemoteLogManager
import org.apache.kafka.server.quota.ReplicationQuotaManager
import org.apache.kafka.storage.internals.log.{LogConfig, UnifiedLog}
import org.apache.kafka.test.TestUtils.assertFutureThrows
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.{Test, Timeout}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito._

import java.net.InetAddress
import java.util
import java.util.Collections.{singletonList, singletonMap}
import java.util.concurrent.ExecutionException
import java.util.{Collections, Properties}
import scala.collection.{Map, Seq}
import scala.jdk.CollectionConverters._
import org.apache.kafka.server.quota.QuotaFactory

@Timeout(100)
class DynamicConfigChangeTest extends KafkaServerTestHarness {
  override def generateConfigs: Seq[KafkaConfig] = {
    val cfg = TestUtils.createBrokerConfig(0)
    List(KafkaConfig.fromProps(cfg))
  }

  @Test
  def testConfigChange(): Unit = {
    val oldVal: java.lang.Long = 100000L
    val newVal: java.lang.Long = 200000L
    val tp = new TopicPartition("test", 0)
    val logConfigs = util.Map.of(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, oldVal.toString)
    createTopic(tp.topic, 1, 1, logConfigs)
    TestUtils.retry(10000) {
      val logOpt = this.brokers.head.logManager.getLog(tp)
      assertTrue(logOpt.isPresent)
      assertEquals(oldVal, logOpt.get.config.flushInterval)
    }
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, tp.topic())
      val op = new AlterConfigOp(new ConfigEntry(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, newVal.toString),
        OpType.SET)
      val resource2 = new ConfigResource(ConfigResource.Type.BROKER, "")
      val op2 = new AlterConfigOp(new ConfigEntry(ServerLogConfigs.LOG_FLUSH_INTERVAL_MS_CONFIG, newVal.toString),
        OpType.SET)
      admin.incrementalAlterConfigs(Map(
        resource -> List(op).asJavaCollection,
        resource2 -> List(op2).asJavaCollection,
      ).asJava).all.get
    } finally {
      admin.close()
    }
    TestUtils.retry(10000) {
      assertEquals(newVal, this.brokers.head.logManager.getLog(tp).get.config.flushInterval)
    }
  }

  @Test
  def testDynamicTopicConfigChange(): Unit = {
    val tp = new TopicPartition("test", 0)
    val oldSegmentSize = 2 * 1024 * 1024
    val logConfigs = util.Map.of(TopicConfig.SEGMENT_BYTES_CONFIG, oldSegmentSize.toString)
    createTopic(tp.topic, 1, 1, logConfigs)
    TestUtils.retry(10000) {
      val logOpt = this.brokers.head.logManager.getLog(tp)
      assertTrue(logOpt.isPresent)
      assertEquals(oldSegmentSize, logOpt.get.config.segmentSize())
    }

    val newSegmentSize = 2 * 1024 * 1024
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, tp.topic())
      val op = new AlterConfigOp(new ConfigEntry(TopicConfig.SEGMENT_BYTES_CONFIG, newSegmentSize.toString),
        OpType.SET)
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
    } finally {
      admin.close()
    }
    val log = brokers.head.logManager.getLog(tp).get
    TestUtils.retry(10000) {
      assertEquals(newSegmentSize, log.config.segmentSize())
    }

    (1 to 50).foreach(i => TestUtils.produceMessage(brokers, tp.topic, i.toString))
    // Verify that the new config is used for all segments
    assertTrue(log.logSegments.stream.allMatch(_.size > 1000), "Log segment size change not applied")
  }

  private def testQuotaConfigChange(entity: ClientQuotaEntity,
                                    user: KafkaPrincipal,
                                    clientId: String): Unit = {
    val admin = createAdminClient()
    try {
      val alterations = util.Arrays.asList(
        new ClientQuotaAlteration(entity, util.Arrays.asList(
          new Op(QuotaConfig.PRODUCER_BYTE_RATE_OVERRIDE_CONFIG, 1000),
          new Op(QuotaConfig.CONSUMER_BYTE_RATE_OVERRIDE_CONFIG, 2000))))
      admin.alterClientQuotas(alterations).all().get()

      val quotaManagers = brokers.head.dataPlaneRequestProcessor.quotas
      TestUtils.retry(10000) {
        val overrideProducerQuota = quotaManagers.produce.quota(user, clientId)
        val overrideConsumerQuota = quotaManagers.fetch.quota(user, clientId)
        assertEquals(Quota.upperBound(1000),
          overrideProducerQuota, s"User $user clientId $clientId must have overridden producer quota of 1000")
        assertEquals(Quota.upperBound(2000),
          overrideConsumerQuota, s"User $user clientId $clientId must have overridden consumer quota of 2000")
      }

      val defaultProducerQuota = Long.MaxValue.asInstanceOf[Double]
      val defaultConsumerQuota = Long.MaxValue.asInstanceOf[Double]

      val removals = util.Arrays.asList(
        new ClientQuotaAlteration(entity, util.Arrays.asList(
          new Op(QuotaConfig.PRODUCER_BYTE_RATE_OVERRIDE_CONFIG, null),
          new Op(QuotaConfig.CONSUMER_BYTE_RATE_OVERRIDE_CONFIG, null))))

      // validate only
      admin.alterClientQuotas(removals, new AlterClientQuotasOptions().validateOnly(true)).all().get()
      assertEquals(Quota.upperBound(1000),
        quotaManagers.produce.quota(user, clientId), s"User $user clientId $clientId must have same producer quota of 1000")
      assertEquals(Quota.upperBound(2000),
        quotaManagers.fetch.quota(user, clientId), s"User $user clientId $clientId must have same consumer quota of 2000")

      admin.alterClientQuotas(removals).all().get()
      TestUtils.retry(10000) {
        val producerQuota = quotaManagers.produce.quota(user, clientId)
        val consumerQuota = quotaManagers.fetch.quota(user, clientId)

        assertEquals(Quota.upperBound(defaultProducerQuota),
          producerQuota, s"User $user clientId $clientId must have reset producer quota to " + defaultProducerQuota)
        assertEquals(Quota.upperBound(defaultConsumerQuota),
          consumerQuota, s"User $user clientId $clientId must have reset consumer quota to " + defaultConsumerQuota)
      }
    } finally {
      admin.close()
    }
  }

  @Test
  def testClientIdQuotaConfigChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(CLIENT_ID, "testClient")
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testUserQuotaConfigChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(USER, "ANONYMOUS")
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testUserClientIdQuotaChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(USER, "ANONYMOUS")
    m.put(CLIENT_ID, "testClient")
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testDefaultClientIdQuotaConfigChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(CLIENT_ID, null)
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testDefaultUserQuotaConfigChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(USER, null)
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testDefaultUserClientIdQuotaConfigChange(): Unit = {
    val m = new util.HashMap[String, String]
    m.put(USER, null)
    m.put(CLIENT_ID, null)
    testQuotaConfigChange(new ClientQuotaEntity(m), KafkaPrincipal.ANONYMOUS, "testClient")
  }

  @Test
  def testIpQuotaInitialization(): Unit = {
    val broker = brokers.head
    val admin = createAdminClient()
    try {
      val alterations = util.Arrays.asList(
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, null)),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, 20))),
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, "1.2.3.4")),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, 10))))
      admin.alterClientQuotas(alterations).all().get()
    } finally {
      admin.close()
    }
    TestUtils.retry(10000) {
      val connectionQuotas = broker.socketServer.connectionQuotas
      assertEquals(10L, connectionQuotas.connectionRateForIp(InetAddress.getByName("1.2.3.4")))
      assertEquals(20L, connectionQuotas.connectionRateForIp(InetAddress.getByName("2.4.6.8")))
    }
  }

  @Test
  def testIpQuotaConfigChange(): Unit = {
    val admin = createAdminClient()
    try {
      val alterations = util.Arrays.asList(
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, null)),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, 20))),
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, "1.2.3.4")),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, 10))))
      admin.alterClientQuotas(alterations).all().get()

      def verifyConnectionQuota(ip: InetAddress, expectedQuota: Integer): Unit = {
        val connectionQuotas = brokers.head.socketServer.connectionQuotas
        TestUtils.retry(10000) {
          val quota = connectionQuotas.connectionRateForIp(ip)
          assertEquals(expectedQuota, quota, s"Unexpected quota for IP $ip")
        }
      }

      val overrideQuotaIp = InetAddress.getByName("1.2.3.4")
      verifyConnectionQuota(overrideQuotaIp, 10)

      val defaultQuotaIp = InetAddress.getByName("2.3.4.5")
      verifyConnectionQuota(defaultQuotaIp, 20)

      val deletions1 = util.Arrays.asList(
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, "1.2.3.4")),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, null))))
      admin.alterClientQuotas(deletions1).all().get()
      verifyConnectionQuota(overrideQuotaIp, 20)

      val deletions2 = util.Arrays.asList(
        new ClientQuotaAlteration(new ClientQuotaEntity(singletonMap(IP, null)),
          singletonList(new Op(QuotaConfig.IP_CONNECTION_RATE_OVERRIDE_CONFIG, null))))
      admin.alterClientQuotas(deletions2).all().get()
      verifyConnectionQuota(overrideQuotaIp, QuotaConfig.IP_CONNECTION_RATE_DEFAULT)
    } finally {
      admin.close()
    }
  }

  private def tempTopic() : String = "testTopic" + random.nextInt(1000000)

  @Test
  def testConfigChangeOnNonExistingTopicWithAdminClient(): Unit = {
    val topic = tempTopic()
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, topic)
      val op = new AlterConfigOp(new ConfigEntry(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, "10000"), OpType.SET)
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
      fail("Should fail with UnknownTopicOrPartitionException for topic doesn't exist")
    } catch {
      case e: ExecutionException =>
        assertTrue(e.getCause.isInstanceOf[UnknownTopicOrPartitionException])
    } finally {
      admin.close()
    }
  }

  @Test
  def testIncrementalAlterDefaultTopicConfig(): Unit = {
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.TOPIC, "")
      val op = new AlterConfigOp(new ConfigEntry(TopicConfig.FLUSH_MESSAGES_INTERVAL_CONFIG, "200000"), OpType.SET)
      val future = admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all
      assertFutureThrows(classOf[InvalidRequestException], future)
    } finally {
      admin.close()
    }
  }

  private def setBrokerConfigs(brokerId: String, newValue: Long): Unit = alterBrokerConfigs(brokerId, newValue, OpType.SET)
  private def deleteBrokerConfigs(brokerId: String): Unit = alterBrokerConfigs(brokerId, 0, OpType.DELETE)
  private def alterBrokerConfigs(brokerId: String, newValue: Long, op: OpType): Unit = {
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.BROKER, brokerId)
      val configOp = new AlterConfigOp(new ConfigEntry(QuotaConfig.LEADER_REPLICATION_THROTTLED_RATE_CONFIG, newValue.toString), op)
      val configOp2 = new AlterConfigOp(new ConfigEntry(QuotaConfig.FOLLOWER_REPLICATION_THROTTLED_RATE_CONFIG, newValue.toString), op)
      val configOp3 = new AlterConfigOp(new ConfigEntry(QuotaConfig.REPLICA_ALTER_LOG_DIRS_IO_MAX_BYTES_PER_SECOND_CONFIG, newValue.toString), op)
      val configOps = List(configOp, configOp2, configOp3).asJavaCollection
      admin.incrementalAlterConfigs(Map(
        resource -> configOps,
      ).asJava).all.get
    } finally {
      admin.close()
    }
  }

  @Test
  def testBrokerIdConfigChangeAndDelete(): Unit = {
    val newValue: Long = 100000L
    val brokerId: String = this.brokers.head.config.brokerId.toString
    setBrokerConfigs(brokerId, newValue)
    for (b <- this.brokers) {
      val value = if (b.config.brokerId.toString == brokerId) newValue else QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT
      TestUtils.retry(10000) {
        assertEquals(value, b.quotaManagers.leader.upperBound)
        assertEquals(value, b.quotaManagers.follower.upperBound)
        assertEquals(value, b.quotaManagers.alterLogDirs.upperBound)
      }
    }
    deleteBrokerConfigs(brokerId)
    for (b <- this.brokers) {
      TestUtils.retry(10000) {
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.leader.upperBound)
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.follower.upperBound)
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.alterLogDirs.upperBound)
      }
    }
  }

  @Test
  def testDefaultBrokerIdConfigChangeAndDelete(): Unit = {
    val newValue: Long = 100000L
    val brokerId: String = ""
    setBrokerConfigs(brokerId, newValue)
    for (b <- this.brokers) {
      TestUtils.retry(10000) {
        assertEquals(newValue, b.quotaManagers.leader.upperBound)
        assertEquals(newValue, b.quotaManagers.follower.upperBound)
        assertEquals(newValue, b.quotaManagers.alterLogDirs.upperBound)
      }
    }
    deleteBrokerConfigs(brokerId)
    for (b <- this.brokers) {
      TestUtils.retry(10000) {
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.leader.upperBound)
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.follower.upperBound)
        assertEquals(QuotaConfig.QUOTA_BYTES_PER_SECOND_DEFAULT, b.quotaManagers.alterLogDirs.upperBound)
      }
    }
  }

  @Test
  def testDefaultAndBrokerIdConfigChange(): Unit = {
    val newValue: Long = 100000L
    val brokerId: String = this.brokers.head.config.brokerId.toString
    setBrokerConfigs(brokerId, newValue)
    val newDefaultValue: Long = 200000L
    setBrokerConfigs("", newDefaultValue)
    for (b <- this.brokers) {
      val value = if (b.config.brokerId.toString == brokerId) newValue else newDefaultValue
      TestUtils.retry(10000) {
        assertEquals(value, b.quotaManagers.leader.upperBound)
        assertEquals(value, b.quotaManagers.follower.upperBound)
        assertEquals(value, b.quotaManagers.alterLogDirs.upperBound)
      }
    }
  }

  @Test
  def testDynamicGroupConfigChange(): Unit = {
    val newSessionTimeoutMs = 50000
    val consumerGroupId = "group-foo"
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.GROUP, consumerGroupId)
      val op = new AlterConfigOp(
        new ConfigEntry(GroupConfig.CONSUMER_SESSION_TIMEOUT_MS_CONFIG, newSessionTimeoutMs.toString),
        OpType.SET
      )
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
    } finally {
      admin.close()
    }

    TestUtils.retry(10000) {
      brokers.head.groupCoordinator.groupMetadataTopicConfigs()
      val configOpt = brokerServers.head.groupCoordinator.groupConfig(consumerGroupId)
      assertTrue(configOpt.isPresent)
    }

    val groupConfig = brokerServers.head.groupCoordinator.groupConfig(consumerGroupId).get()
    assertEquals(Optional.of(newSessionTimeoutMs), groupConfig.consumerSessionTimeoutMs())
  }

  @Test
  def testDynamicShareGroupConfigChange(): Unit = {
    val newRecordLockDurationMs = 50000
    val shareGroupId = "group-foo"
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.GROUP, shareGroupId)
      val op = new AlterConfigOp(
        new ConfigEntry(GroupConfig.SHARE_RECORD_LOCK_DURATION_MS_CONFIG, newRecordLockDurationMs.toString),
        OpType.SET
      )
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
    } finally {
      admin.close()
    }

    TestUtils.retry(10000) {
      brokers.head.groupCoordinator.groupMetadataTopicConfigs()
      val configOpt = brokerServers.head.groupCoordinator.groupConfig(shareGroupId)
      assertTrue(configOpt.isPresent)
    }

    val groupConfig = brokerServers.head.groupCoordinator.groupConfig(shareGroupId).get()
    assertEquals(Optional.of(newRecordLockDurationMs), groupConfig.shareRecordLockDurationMs)
  }

  @Test
  def testIncrementalAlterDefaultGroupConfig(): Unit = {
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.GROUP, "")
      val op = new AlterConfigOp(new ConfigEntry(GroupConfig.CONSUMER_SESSION_TIMEOUT_MS_CONFIG, "200000"), OpType.SET)
      val future = admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all
      assertFutureThrows(classOf[InvalidRequestException], future)
    } finally {
      admin.close()
    }
  }

  @Test
  def testDynamicGroupCoordinatorConfigChange(): Unit = {
    val newCachedBufferMaxBytes = 2 * 1024 * 1024
    val brokerId: String = this.brokers.head.config.brokerId.toString
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.BROKER, brokerId)
      val op = new AlterConfigOp(
        new ConfigEntry(GroupCoordinatorConfig.CACHED_BUFFER_MAX_BYTES_CONFIG, newCachedBufferMaxBytes.toString),
        OpType.SET
      )
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
    } finally {
      admin.close()
    }

    for (b <- this.brokers) {
      val value = if (b.config.brokerId.toString == brokerId) newCachedBufferMaxBytes else GroupCoordinatorConfig.CACHED_BUFFER_MAX_BYTES_DEFAULT
      TestUtils.retry(10000) {
        assertEquals(value, b.config.groupCoordinatorConfig.cachedBufferMaxBytes())
      }
    }
  }

  @Test
  def testDynamicShareCoordinatorConfigChange(): Unit = {
    val newCachedBufferMaxBytes = 2 * 1024 * 1024
    val brokerId: String = this.brokers.head.config.brokerId.toString
    val admin = createAdminClient()
    try {
      val resource = new ConfigResource(ConfigResource.Type.BROKER, brokerId)
      val op = new AlterConfigOp(
        new ConfigEntry(ShareCoordinatorConfig.CACHED_BUFFER_MAX_BYTES_CONFIG, newCachedBufferMaxBytes.toString),
        OpType.SET
      )
      admin.incrementalAlterConfigs(Map(resource -> List(op).asJavaCollection).asJava).all.get
    } finally {
      admin.close()
    }

    for (b <- this.brokers) {
      val value = if (b.config.brokerId.toString == brokerId) newCachedBufferMaxBytes else ShareCoordinatorConfig.CACHED_BUFFER_MAX_BYTES_DEFAULT
      TestUtils.retry(10000) {
        assertEquals(value, b.config.shareCoordinatorConfig.shareCoordinatorCachedBufferMaxBytes())
      }
    }
  }

  private def createAdminClient(): Admin = {
    val props = new Properties()
    props.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers())
    Admin.create(props)
  }
}

class DynamicConfigChangeUnitTest {

  @Test
  def shouldParseReplicationQuotaProperties(): Unit = {
    val configHandler: TopicConfigHandler = new TopicConfigHandler(null, null, null)
    val props: Properties = new Properties()

    //Given
    props.put(QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG, "0:101,0:102,1:101,1:102")

    //When/Then
    assertEquals(Seq(0,1), configHandler.parseThrottledPartitions(props, 102, QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG))
    assertEquals(Seq(), configHandler.parseThrottledPartitions(props, 103, QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG))
  }

  @Test
  def shouldParseWildcardReplicationQuotaProperties(): Unit = {
    val configHandler: TopicConfigHandler = new TopicConfigHandler(null, null, null)
    val props: Properties = new Properties()

    //Given
    props.put(QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG, "*")

    //When
    val result = configHandler.parseThrottledPartitions(props, 102, QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG)

    //Then
    assertEquals(ReplicationQuotaManager.ALL_REPLICAS.asScala.map(_.toInt).toSeq, result)
  }

  @Test
  def shouldParseRegardlessOfWhitespaceAroundValues(): Unit = {
    def parse(configHandler: TopicConfigHandler, value: String): Seq[Int] = {
      val props = new Properties()
      props.put(QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG, value)
      configHandler.parseThrottledPartitions(props, 102, QuotaConfig.LEADER_REPLICATION_THROTTLED_REPLICAS_CONFIG)
    }
    val configHandler: TopicConfigHandler = new TopicConfigHandler(null, null, null)
    assertEquals(ReplicationQuotaManager.ALL_REPLICAS.asScala.map(_.toInt).toSeq, parse(configHandler, "* "))
    assertEquals(Seq(), parse(configHandler, " "))
    assertEquals(Seq(6), parse(configHandler, "6:102"))
    assertEquals(Seq(6), parse(configHandler, "6:102 "))
    assertEquals(Seq(6), parse(configHandler, " 6:102"))
  }

  @Test
  def shouldParseReplicationQuotaReset(): Unit = {
    val configHandler: TopicConfigHandler = new TopicConfigHandler(null, null, null)
    val props: Properties = new Properties()

    //Given
    props.put(QuotaConfig.FOLLOWER_REPLICATION_THROTTLED_REPLICAS_CONFIG, "")

    //When
    val result = configHandler.parseThrottledPartitions(props, 102, QuotaConfig.FOLLOWER_REPLICATION_THROTTLED_REPLICAS_CONFIG)

    //Then
    assertEquals(Seq(), result)
  }

  @Test
  def testEnableRemoteLogStorageOnTopic(): Unit = {
    val topic = "test-topic"
    val topicUuid = Uuid.randomUuid()
    val rlm: RemoteLogManager = mock(classOf[RemoteLogManager])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val metadataCache = mock(classOf[MetadataCache])
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(metadataCache.getTopicId(topic)).thenReturn(topicUuid)

    val tp0 = new TopicPartition(topic, 0)
    val log0: UnifiedLog = mock(classOf[UnifiedLog])
    val partition0: Partition = mock(classOf[Partition])
    when(log0.topicPartition).thenReturn(tp0)
    when(log0.remoteLogEnabled()).thenReturn(true)
    when(partition0.isLeader).thenReturn(true)
    when(replicaManager.onlinePartition(tp0)).thenReturn(Some(partition0))
    when(log0.config).thenReturn(new LogConfig(Collections.emptyMap()))

    val tp1 = new TopicPartition(topic, 1)
    val log1: UnifiedLog = mock(classOf[UnifiedLog])
    val partition1: Partition = mock(classOf[Partition])
    when(log1.topicPartition).thenReturn(tp1)
    when(log1.remoteLogEnabled()).thenReturn(true)
    when(partition1.isLeader).thenReturn(false)
    when(replicaManager.onlinePartition(tp1)).thenReturn(Some(partition1))
    when(log1.config).thenReturn(new LogConfig(Collections.emptyMap()))

    val leaderPartitionsArg: ArgumentCaptor[util.Set[TopicPartitionLog]] = ArgumentCaptor.forClass(classOf[util.Set[TopicPartitionLog]])
    val followerPartitionsArg: ArgumentCaptor[util.Set[TopicPartitionLog]] = ArgumentCaptor.forClass(classOf[util.Set[TopicPartitionLog]])
    doNothing().when(rlm).onLeadershipChange(leaderPartitionsArg.capture(), followerPartitionsArg.capture(), any())

    val isRemoteLogEnabledBeforeUpdate = false
    val configHandler: TopicConfigHandler = new TopicConfigHandler(replicaManager, null, null)
    configHandler.maybeUpdateRemoteLogComponents(topic, Seq(log0, log1), isRemoteLogEnabledBeforeUpdate, false)
    assertEquals(Collections.singleton(partition0), leaderPartitionsArg.getValue)
    assertEquals(Collections.singleton(partition1), followerPartitionsArg.getValue)
  }

  @Test
  def testEnableRemoteLogStorageOnTopicOnAlreadyEnabledTopic(): Unit = {
    val topic = "test-topic"
    val tp0 = new TopicPartition(topic, 0)
    val rlm: RemoteLogManager = mock(classOf[RemoteLogManager])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val partition: Partition = mock(classOf[Partition])
    when(replicaManager.remoteLogManager).thenReturn(Some(rlm))
    when(replicaManager.onlinePartition(tp0)).thenReturn(Some(partition))

    val log0: UnifiedLog = mock(classOf[UnifiedLog])
    when(log0.remoteLogEnabled()).thenReturn(true)
    doNothing().when(rlm).onLeadershipChange(any(), any(), any())
    when(log0.config).thenReturn(new LogConfig(Collections.emptyMap()))
    when(log0.topicPartition).thenReturn(tp0)
    when(partition.isLeader).thenReturn(true)

    val isRemoteLogEnabledBeforeUpdate = true
    val configHandler: TopicConfigHandler = new TopicConfigHandler(replicaManager, null, null)
    configHandler.maybeUpdateRemoteLogComponents(topic, Seq(log0), isRemoteLogEnabledBeforeUpdate, false)
    verify(rlm, never()).onLeadershipChange(any(), any(), any())
  }

  @Test
  def testDisklessTopicConfigUpdateCallsInklessMetadataView(): Unit = {
    val topic = "diskless-topic"
    val logManager = mock(classOf[org.apache.kafka.storage.internals.log.LogManager])
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    val inklessMetadataView = mock(classOf[kafka.server.metadata.InklessMetadataView])
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.inklessMetadataView()).thenReturn(inklessMetadataView)
    // No local logs — simulates a diskless topic
    when(logManager.logsByTopic(topic)).thenReturn(util.List.of[UnifiedLog]())

    val quotas = mock(classOf[QuotaFactory.QuotaManagers])
    when(quotas.leader).thenReturn(mock(classOf[ReplicationQuotaManager]))
    when(quotas.follower).thenReturn(mock(classOf[ReplicationQuotaManager]))

    val topicConfig = new Properties()
    topicConfig.put(TopicConfig.RETENTION_MS_CONFIG, "3600000")

    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createBrokerConfig(0, port = 9092))
    val configHandler = new TopicConfigHandler(replicaManager, kafkaConfig, quotas)
    configHandler.processConfigChanges(topic, topicConfig)

    verify(inklessMetadataView).updateTopicConfig(topic, topicConfig)
  }

  /**
   * Drives TopicConfigHandler against a real InklessMetadataView (not a mock) so the assertions are on
   * the config the diskless produce and retention paths would read, rather than on the handler's calls.
   *
   * @param localLogs logs this broker holds for the topic; a non-empty value is what every consolidated
   *                  topic and every switched topic with a classic prefix looks like on a replica broker.
   */
  private def topicConfigHandlerWithInklessView(
    topic: String,
    publishedTopicConfig: Properties,
    localLogs: Seq[UnifiedLog],
    brokerDefaults: util.Map[String, Object]
  ): (TopicConfigHandler, InklessMetadataView) = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    when(metadataCache.topicConfig(topic)).thenReturn(publishedTopicConfig)
    val inklessMetadataView = new InklessMetadataView(metadataCache, () => brokerDefaults)

    val logManager = mock(classOf[org.apache.kafka.storage.internals.log.LogManager])
    when(logManager.logsByTopic(topic)).thenReturn(localLogs.asJava)
    val replicaManager: ReplicaManager = mock(classOf[ReplicaManager])
    when(replicaManager.logManager).thenReturn(logManager)
    when(replicaManager.inklessMetadataView()).thenReturn(inklessMetadataView)
    when(replicaManager.metadataCache).thenReturn(metadataCache)
    when(replicaManager.remoteLogManager).thenReturn(None)
    localLogs.foreach(log => when(replicaManager.onlinePartition(log.topicPartition)).thenReturn(None))

    val quotas = mock(classOf[QuotaFactory.QuotaManagers])
    when(quotas.leader).thenReturn(mock(classOf[ReplicationQuotaManager]))
    when(quotas.follower).thenReturn(mock(classOf[ReplicationQuotaManager]))

    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createBrokerConfig(0, port = 9092))
    (new TopicConfigHandler(replicaManager, kafkaConfig, quotas), inklessMetadataView)
  }

  private def localLog(topic: String, remoteLogEnabled: Boolean): UnifiedLog = {
    val log = mock(classOf[UnifiedLog])
    when(log.topicPartition).thenReturn(new TopicPartition(topic, 0))
    when(log.remoteLogEnabled()).thenReturn(remoteLogEnabled)
    when(log.config).thenReturn(new LogConfig(Collections.emptyMap()))
    log
  }

  private def disklessTopicProps(remoteStorageEnabled: Boolean, overrides: (String, String)*): Properties = {
    val props = new Properties()
    props.put(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    if (remoteStorageEnabled) props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    overrides.foreach { case (k, v) => props.put(k, v) }
    props
  }

  /**
   * Both diskless topic kinds that hold a local log on this broker: a consolidated topic
   * (remoteStorageEnabled = true) and a topic switched from classic without consolidation.
   */
  @ParameterizedTest(name = "remoteStorageEnabled={0}")
  @ValueSource(booleans = Array(true, false))
  def testDisklessTopicWithLocalLogConfigUpdateReachesInklessMetadataView(remoteStorageEnabled: Boolean): Unit = {
    val topic = if (remoteStorageEnabled) "consolidating-diskless-topic" else "switched-diskless-topic"
    val initialMaxMessageBytes = "1048588"
    val raisedMaxMessageBytes = "6291456"
    val (configHandler, inklessMetadataView) = topicConfigHandlerWithInklessView(
      topic,
      disklessTopicProps(remoteStorageEnabled, TopicConfig.MAX_MESSAGE_BYTES_CONFIG -> initialMaxMessageBytes),
      // Consolidated: ReplicaManager takes the classic makeLeader branch, so every replica has a local log.
      // Switched without consolidation: the pre-switch data stays on local disk, so the log exists too.
      // Which of the two it is does not reach TopicConfigHandler, hence the local log is injected here.
      Seq(localLog(topic, remoteLogEnabled = remoteStorageEnabled)),
      Collections.singletonMap(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, initialMaxMessageBytes)
    )

    // Seeds the leader's cached LogConfig at the initial limit; with no entry there is nothing to go stale.
    assertEquals(initialMaxMessageBytes.toInt, inklessMetadataView.getTopicConfig(topic).maxMessageSize)

    // The switched case is modelled after the switch: post-switch config, classic prefix still on disk.
    configHandler.processConfigChanges(
      topic,
      disklessTopicProps(remoteStorageEnabled, TopicConfig.MAX_MESSAGE_BYTES_CONFIG -> raisedMaxMessageBytes)
    )

    assertEquals(raisedMaxMessageBytes.toInt, inklessMetadataView.getTopicConfig(topic).maxMessageSize,
      "A raised max.message.bytes must reach the diskless append path on a broker holding a local log " +
        "for the topic, otherwise produces are rejected with MESSAGE_TOO_LARGE against the old limit")
  }

  @Test
  def testRetentionConfigUpdateReachesInklessMetadataViewForConsolidatingTopic(): Unit = {
    val topic = "consolidating-diskless-topic-retention"
    val (configHandler, inklessMetadataView) = topicConfigHandlerWithInklessView(
      topic,
      disklessTopicProps(remoteStorageEnabled = true,
        TopicConfig.RETENTION_MS_CONFIG -> "604800000",
        TopicConfig.RETENTION_BYTES_CONFIG -> "-1",
        TopicConfig.CLEANUP_POLICY_CONFIG -> TopicConfig.CLEANUP_POLICY_DELETE),
      Seq(localLog(topic, remoteLogEnabled = true)),
      Collections.emptyMap[String, Object]()
    )

    val seeded = inklessMetadataView.getTopicConfig(topic)
    assertEquals(604800000L, seeded.retentionMs)
    assertEquals(-1L, seeded.retentionSize)

    configHandler.processConfigChanges(topic, disklessTopicProps(remoteStorageEnabled = true,
      TopicConfig.RETENTION_MS_CONFIG -> "3600000",
      TopicConfig.RETENTION_BYTES_CONFIG -> "1048576",
      TopicConfig.CLEANUP_POLICY_CONFIG -> TopicConfig.CLEANUP_POLICY_DELETE))

    // Whole-log retention for a consolidating topic is RemoteLogManager on the local log.
    // RetentionEnforcer skips these topics and does not read the cached values.
    val updated = inklessMetadataView.getTopicConfig(topic)
    assertEquals(3600000L, updated.retentionMs, "Shortened retention.ms must replace the cached value")
    assertEquals(1048576L, updated.retentionSize, "Changed retention.bytes must replace the cached value")
    assertTrue(updated.delete, "cleanup.policy must still be read from the refreshed entry")
  }

  @Test
  def testClassicTopicConfigUpdateDoesNotPopulateInklessMetadataView(): Unit = {
    val topic = "classic-topic"
    val publishedTopicConfig = new Properties()
    publishedTopicConfig.put(TopicConfig.RETENTION_MS_CONFIG, "7200000")
    val (configHandler, inklessMetadataView) = topicConfigHandlerWithInklessView(
      topic,
      publishedTopicConfig,
      Seq(localLog(topic, remoteLogEnabled = false)),
      Collections.emptyMap[String, Object]()
    )

    val alteredTopicConfig = new Properties()
    alteredTopicConfig.put(TopicConfig.RETENTION_MS_CONFIG, "3600000")
    configHandler.processConfigChanges(topic, alteredTopicConfig)

    // Lazy population is preserved by updateTopicConfig's computeIfPresent, not by the caller: a topic
    // never read by a diskless path must still resolve from the metadata cache on first access.
    assertEquals(7200000L, inklessMetadataView.getTopicConfig(topic).retentionMs)
    verify(inklessMetadataView.metadataCache, times(1)).topicConfig(topic)
  }

  /**
   * Builds a BrokerConfigHandler whose QuotaManagers carry a real consolidation quota manager
   * (so we can assert on upperBound) and mocked replication quota managers (irrelevant here).
   */
  private def brokerConfigHandlerWithConsolidationQuota(
    kafkaConfig: KafkaConfig
  ): (BrokerConfigHandler, ReplicationQuotaManager) = {
    // processConfigChanges routes through DynamicBrokerConfig.updateBrokerConfig which calls
    // processReconfiguration; that reads currentConfig, which is null until initialize() is called.
    kafkaConfig.dynamicConfig.initialize(None)
    val metrics = new org.apache.kafka.common.metrics.Metrics()
    val quotaConfig = new org.apache.kafka.server.config.ReplicationQuotaManagerConfig(
      kafkaConfig.quotaConfig.numReplicationQuotaSamples,
      kafkaConfig.quotaConfig.replicationQuotaWindowSizeSeconds)
    val consolidationQuota = new ReplicationQuotaManager(
      quotaConfig, metrics, org.apache.kafka.server.quota.QuotaType.DISKLESS_CONSOLIDATION_FETCH,
      org.apache.kafka.common.utils.Time.SYSTEM)
    // Seed from the static config value, mirroring QuotaFactory.instantiate.
    consolidationQuota.updateQuota(new Quota(kafkaConfig.disklessConsolidationFetchRateLimitBytesPerSecond.toDouble, true))

    val replicaQuota = mock(classOf[ReplicationQuotaManager])
    val quotas = mock(classOf[QuotaFactory.QuotaManagers])
    when(quotas.leader).thenReturn(replicaQuota)
    when(quotas.follower).thenReturn(replicaQuota)
    when(quotas.alterLogDirs).thenReturn(replicaQuota)
    when(quotas.disklessConsolidationFetch).thenReturn(consolidationQuota)

    (new BrokerConfigHandler(kafkaConfig, quotas), consolidationQuota)
  }

  @Test
  def testConsolidationFetchRateLimitDynamicUpdate(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createBrokerConfig(0, port = 9092))
    val (handler, consolidationQuota) = brokerConfigHandlerWithConsolidationQuota(kafkaConfig)
    // Default static value: rate limiting disabled.
    assertEquals(ServerConfigs.DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT,
      consolidationQuota.upperBound)

    val props = new Properties()
    props.put(ServerConfigs.DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_CONFIG, "1048576")
    handler.processConfigChanges(kafkaConfig.brokerId.toString, props)

    assertEquals(1048576L, consolidationQuota.upperBound)
  }

  @Test
  def testConsolidationFetchRateLimitStaticValuePreservedOnUnrelatedDynamicChange(): Unit = {
    // Static config sets a non-default limit; mirrors operator setting it in server.properties.
    val cfg = TestUtils.createBrokerConfig(0, port = 9092)
    cfg.put(ServerConfigs.DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_CONFIG, "2097152")
    val kafkaConfig = KafkaConfig.fromProps(cfg)
    val (handler, consolidationQuota) = brokerConfigHandlerWithConsolidationQuota(kafkaConfig)
    assertEquals(2097152L, consolidationQuota.upperBound)

    // An unrelated dynamic config change must NOT clobber the statically-configured limit.
    // (Reading via getOrDefault->MAX_VALUE, as the replication throttles do, would break this.)
    val props = new Properties()
    props.put(QuotaConfig.LEADER_REPLICATION_THROTTLED_RATE_CONFIG, "500000")
    handler.processConfigChanges(kafkaConfig.brokerId.toString, props)

    assertEquals(2097152L, consolidationQuota.upperBound)
  }

  @Test
  def testInklessControlPlaneConnectionStringChangeInvalidatesTheGate(): Unit = {
    val invalidations = new java.util.concurrent.atomic.AtomicInteger()
    val gate = new AvailabilityGatedControlPlane(
      () => new InklessConfig(java.util.Map.of("control.plane.class",
        classOf[io.aiven.inkless.control_plane.InMemoryControlPlane].getCanonicalName)),
      _ => mock(classOf[ControlPlane]),
      org.apache.kafka.common.utils.Time.SYSTEM) {
      override def invalidate(): Unit = {
        invalidations.incrementAndGet()
        super.invalidate()
      }
    }

    val baseProps = TestUtils.createBrokerConfig(0, port = 8181)
    baseProps.put("inkless.control.plane.connection.string", "jdbc:postgresql://old/db")
    val oldConfig = KafkaConfig.fromProps(baseProps)

    val newProps = TestUtils.createBrokerConfig(0, port = 8181)
    newProps.put("inkless.control.plane.connection.string", "jdbc:postgresql://new/db")
    val newConfig = KafkaConfig.fromProps(newProps)

    val reconfigurable = new DynamicInklessControlPlaneConfig(gate)
    assertEquals(
      util.Set.of(
        "inkless.control.plane.connection.string",
        "inkless.control.plane.read.connection.string",
        "inkless.control.plane.read.primary.connection.string",
        "inkless.control.plane.write.connection.string"),
      reconfigurable.reconfigurableConfigs)

    reconfigurable.validateReconfiguration(newConfig)
    reconfigurable.reconfigure(oldConfig, newConfig)

    assertEquals(1, invalidations.get())
    gate.close()
  }

  @Test
  def testInklessControlPlaneConnectionStringEmptiedTakesGateOutOfService(): Unit = {
    val takeOutOfServiceCalls = new java.util.concurrent.atomic.AtomicInteger()
    val gate = new AvailabilityGatedControlPlane(
      () => new InklessConfig(java.util.Map.of("control.plane.class",
        classOf[io.aiven.inkless.control_plane.InMemoryControlPlane].getCanonicalName)),
      // The real factory raises ControlPlaneNotConfiguredException for an empty connection string,
      // while parsing its configuration and before it opens a socket. The gate's reconciler rebuilds from the
      // current configuration after a takedown, so a factory that ignored that would report the
      // control plane back in service.
      _ => throw new ControlPlaneNotConfiguredException("connection.string is missing"),
      org.apache.kafka.common.utils.Time.SYSTEM) {
      override def takeOutOfService(reason: ControlPlaneAvailability.UnavailableReason): Unit = {
        takeOutOfServiceCalls.incrementAndGet()
        super.takeOutOfService(reason)
      }
    }

    val baseProps = TestUtils.createBrokerConfig(0, port = 8181)
    baseProps.put("inkless.control.plane.connection.string", "jdbc:postgresql://old/db")
    val oldConfig = KafkaConfig.fromProps(baseProps)

    val newProps = TestUtils.createBrokerConfig(0, port = 8181)
    newProps.put("inkless.control.plane.connection.string", "")
    val newConfig = KafkaConfig.fromProps(newProps)

    val reconfigurable = new DynamicInklessControlPlaneConfig(gate)
    reconfigurable.validateReconfiguration(newConfig)
    reconfigurable.reconfigure(oldConfig, newConfig)

    assertEquals(1, takeOutOfServiceCalls.get())
    assertEquals(ControlPlaneAvailability.State.UNAVAILABLE, gate.availability().state())
    gate.close()
  }

  @Test
  def testInklessControlPlaneReadPrimaryConnectionStringEmptiedTakesGateOutOfService(): Unit = {
    val takeOutOfServiceCalls = new java.util.concurrent.atomic.AtomicInteger()
    val gate = new AvailabilityGatedControlPlane(
      () => new InklessConfig(java.util.Map.of("control.plane.class",
        classOf[io.aiven.inkless.control_plane.InMemoryControlPlane].getCanonicalName)),
      _ => throw new ControlPlaneNotConfiguredException("read.primary.connection.string is missing"),
      org.apache.kafka.common.utils.Time.SYSTEM) {
      override def takeOutOfService(reason: ControlPlaneAvailability.UnavailableReason): Unit = {
        takeOutOfServiceCalls.incrementAndGet()
        super.takeOutOfService(reason)
      }
    }

    val baseProps = TestUtils.createBrokerConfig(0, port = 8181)
    baseProps.put("inkless.control.plane.connection.string", "jdbc:postgresql://primary/db")
    baseProps.put("inkless.control.plane.read.primary.connection.string", "jdbc:postgresql://primary/db-r")
    val oldConfig = KafkaConfig.fromProps(baseProps)

    val newProps = TestUtils.createBrokerConfig(0, port = 8181)
    newProps.put("inkless.control.plane.connection.string", "jdbc:postgresql://primary/db")
    newProps.put("inkless.control.plane.read.primary.connection.string", "")
    val newConfig = KafkaConfig.fromProps(newProps)

    val reconfigurable = new DynamicInklessControlPlaneConfig(gate)
    reconfigurable.validateReconfiguration(newConfig)
    reconfigurable.reconfigure(oldConfig, newConfig)

    assertEquals(1, takeOutOfServiceCalls.get())
    assertEquals(ControlPlaneAvailability.State.UNAVAILABLE, gate.availability().state())
    gate.close()
  }
}
