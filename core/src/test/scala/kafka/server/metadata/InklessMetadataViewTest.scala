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
// Copyright (c) 2024 Aiven, Helsinki, Finland. https://aiven.io/

package kafka.server.metadata

import io.aiven.inkless.delete.{FileCleanerMetrics, TopicPurgerMetrics}
import org.apache.kafka.common.config.{ConfigResource, TopicConfig}
import org.apache.kafka.common.{DirectoryId, TopicIdPartition, TopicPartition, Uuid}
import org.apache.kafka.common.utils.{LogCaptureAppender, MockTime}
import org.apache.kafka.common.metadata.{ConfigRecord, PartitionChangeRecord, PartitionRecord, RegisterBrokerRecord, TopicRecord}
import org.apache.kafka.image.{MetadataDelta, MetadataImage, MetadataProvenance, TopicImage, TopicsDelta, TopicsImage}
import org.apache.kafka.metadata.{InitDisklessLogFields, KRaftMetadataCache, LeaderRecoveryState, PartitionRegistration}
import org.apache.kafka.server.metrics.{KafkaMetricsGroup, KafkaYammerMetrics}
import com.yammer.metrics.core.Gauge
import org.apache.logging.log4j.Level
import org.junit.jupiter.api.{BeforeEach, Nested, Test}
import org.junit.jupiter.api.Assertions._
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito._

import java.util.function.Supplier
import java.util
import java.util.Properties
import scala.util.Using

class InklessMetadataViewTest {
  private var metadataCache: KRaftMetadataCache = _
  private var configSupplier: Supplier[util.Map[String, Object]] = _
  private var metadataView: InklessMetadataView = _

  @BeforeEach
  def setup(): Unit = {
    metadataCache = mock(classOf[KRaftMetadataCache])
    configSupplier = mock(classOf[Supplier[util.Map[String, Object]]])
    metadataView = new InklessMetadataView(metadataCache, configSupplier)
  }

  @Test
  def testGetDefaultConfigFiltersNullValues(): Unit = {
    // Setup a map with some null values
    val originalConfig = new util.HashMap[String, Object]()
    originalConfig.put("key1", "value1")
    originalConfig.put("key2", null)
    originalConfig.put("key3", Integer.valueOf(42))
    originalConfig.put("key4", null)

    // Configure the mock to return our test map
    when(configSupplier.get()).thenReturn(originalConfig)

    // Call the method under test
    val filteredConfig = metadataView.getDefaultConfig

    // Verify null values were filtered out
    assertEquals(2, filteredConfig.size)
    assertTrue(filteredConfig.containsKey("key1"))
    assertEquals("value1", filteredConfig.get("key1"))
    assertFalse(filteredConfig.containsKey("key2"))
    assertTrue(filteredConfig.containsKey("key3"))
    assertEquals(Integer.valueOf(42), filteredConfig.get("key3"))
    assertFalse(filteredConfig.containsKey("key4"))
  }

  @Test
  def testGetDefaultConfigWithNoNullValues(): Unit = {
    // Setup a map with no null values
    val originalConfig = new util.HashMap[String, Object]()
    originalConfig.put("key1", "value1")
    originalConfig.put("key2", "value2")

    // Configure the mock to return our test map
    when(configSupplier.get()).thenReturn(originalConfig)

    // Call the method under test
    val filteredConfig = metadataView.getDefaultConfig

    // Verify the filtered map contains all original entries
    assertEquals(2, filteredConfig.size)
    assertEquals("value1", filteredConfig.get("key1"))
    assertEquals("value2", filteredConfig.get("key2"))
  }

  @Test
  def testGetDefaultConfigWithEmptyMap(): Unit = {
    // Setup an empty map
    val originalConfig = new util.HashMap[String, Object]()

    // Configure the mock to return our test map
    when(configSupplier.get()).thenReturn(originalConfig)

    // Call the method under test
    val filteredConfig = metadataView.getDefaultConfig

    // Verify the filtered map is empty
    assertTrue(filteredConfig.isEmpty)
  }

  @Test
  def testIsDisklessTopic(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)

    // Each tuple contains: (description, properties object, expected result)
    val testCases = Seq(
      ("diskless=true", createTopicProps(diskless = Some("true")), true),
      ("case-insensitive", createTopicProps(diskless = Some("TRUE")), true),
      ("empty properties", new Properties(), false),
      ("unrelated properties", {val p = new Properties(); p.put("foo", "bar"); p}, false),
    )

    val topicNames = testCases.map { case (description, _, _) => description.replaceAll(" ", "-") }
    stubTopicConfigs(metadataCache, topicNames.zip(testCases.map(_._2)).toMap)

    testCases.zip(topicNames).foreach { case ((description, _, expected), topicName) =>
      assertEquals(expected, metadataView.isDisklessTopic(topicName), s"Failed on case: '$description'")
    }
  }

  @Test
  def testIsRemoteStorageEnabled(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)

    // Each tuple contains: (description, properties object, expected result)
    val testCases = Seq(
      ("remote.log.storage.enable=true", createTopicProps(remoteStorageEnable = Some("true")), true),
      ("case-insensitive", createTopicProps(remoteStorageEnable = Some("TRUE")), true),
      ("remote.log.storage.enable=false", createTopicProps(remoteStorageEnable = Some("false")), false),
      ("empty properties", new Properties(), false),
      ("unrelated properties", {val p = new Properties(); p.put("foo", "bar"); p}, false),
    )

    val topicNames = testCases.map { case (description, _, _) => description.replaceAll(" ", "-") }
    stubTopicConfigs(metadataCache, topicNames.zip(testCases.map(_._2)).toMap)

    testCases.zip(topicNames).foreach { case ((description, _, expected), topicName) =>
      assertEquals(expected, metadataView.isRemoteStorageEnabled(topicName), s"Failed on case: '$description'")
    }
  }

  @Test
  def testIsConsolidatingDisklessTopicTrueOnlyWhenDisklessAndRemoteStorageEnabled(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)

    stubTopicConfigs(metadataCache, Map(
      "consolidating" -> createTopicProps(diskless = Some("true"), remoteStorageEnable = Some("true")),
      "diskless-only" -> createTopicProps(diskless = Some("true")),
      "remote-only" -> createTopicProps(remoteStorageEnable = Some("true")),
      "neither" -> new Properties()))

    assertTrue(metadataView.isConsolidatingDisklessTopic("consolidating"))
    assertFalse(metadataView.isConsolidatingDisklessTopic("diskless-only"))
    assertFalse(metadataView.isConsolidatingDisklessTopic("remote-only"))
    assertFalse(metadataView.isConsolidatingDisklessTopic("neither"))
  }

  @Test
  def testTopicFlagsThrowOnValueThatIsNotBoolean(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache, Map(
      "padded-diskless" -> createTopicProps(diskless = Some(" true")),
      "word-diskless" -> createTopicProps(diskless = Some("yes")),
      "padded-remote" -> createTopicProps(diskless = Some("true"), remoteStorageEnable = Some(" true"))))

    assertThrows(classOf[IllegalArgumentException], () => metadataView.isDisklessTopic("padded-diskless"))
    assertThrows(classOf[IllegalArgumentException], () => metadataView.isDisklessTopic("word-diskless"))
    assertThrows(classOf[IllegalArgumentException], () => metadataView.isRemoteStorageEnabled("padded-remote"))
    assertThrows(classOf[IllegalArgumentException], () => metadataView.isConsolidatingDisklessTopic("padded-remote"))
  }

  @Test
  def testUpdateTopicConfigWarnsOnFlagThatIsNotBoolean(): Unit = {
    Using.resource(LogCaptureAppender.createAndRegister()) { appender =>
      appender.setClassLogger(classOf[InklessMetadataView], Level.WARN)

      metadataView.updateTopicConfig("padded", createTopicProps(diskless = Some(" true"), remoteStorageEnable = Some("TRUE")))
      metadataView.updateTopicConfig("canonical", createTopicProps(diskless = Some("true"), remoteStorageEnable = Some("false")))

      val warnings = appender.getMessages(Level.WARN.name())
      assertEquals(1, warnings.size(), s"Unexpected warnings: $warnings")
      assertTrue(warnings.get(0).contains(s"Topic padded has ${TopicConfig.DISKLESS_ENABLE_CONFIG}=' true'"), warnings.get(0))
    }
  }

  @Test
  def testTopicFlagsReadOneImageWithoutCopyingTopicConfig(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache, Map(
      "consolidating" -> createTopicProps(diskless = Some("true"), remoteStorageEnable = Some("true"))))

    assertTrue(metadataView.isConsolidatingDisklessTopic("consolidating"))
    verify(metadataCache, times(1)).currentImage()

    assertTrue(metadataView.isDisklessTopic("consolidating"))
    assertTrue(metadataView.isRemoteStorageEnabled("consolidating"))
    verify(metadataCache, never()).topicConfig(anyString())
  }

  @Test
  def testIsClusterMaintenanceBrokerSelectsLowestActiveUnfencedBroker(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)

    // Empty cluster returns false.
    when(metadataCache.currentImage()).thenReturn(MetadataImage.EMPTY)
    assertFalse(metadataView.isClusterMaintenanceBroker(1))

    // Lowest unfenced broker not in controlled shutdown wins (broker 1 fenced, broker 2 shutting down -> broker 3).
    val delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
    delta.replay(new RegisterBrokerRecord()
      .setBrokerId(1).setIncarnationId(Uuid.randomUuid()).setFenced(true).setInControlledShutdown(false))
    delta.replay(new RegisterBrokerRecord()
      .setBrokerId(2).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(true))
    delta.replay(new RegisterBrokerRecord()
      .setBrokerId(3).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(false))
    delta.replay(new RegisterBrokerRecord()
      .setBrokerId(4).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(false))
    when(metadataCache.currentImage()).thenReturn(delta.apply(MetadataProvenance.EMPTY))

    assertFalse(metadataView.isClusterMaintenanceBroker(1))
    assertFalse(metadataView.isClusterMaintenanceBroker(2))
    assertTrue(metadataView.isClusterMaintenanceBroker(3))
    assertFalse(metadataView.isClusterMaintenanceBroker(4))

    // When every unfenced broker is in controlled shutdown, fall back to the lowest unfenced ID.
    val allShuttingDown = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
    allShuttingDown.replay(new RegisterBrokerRecord()
      .setBrokerId(1).setIncarnationId(Uuid.randomUuid()).setFenced(true).setInControlledShutdown(false))
    allShuttingDown.replay(new RegisterBrokerRecord()
      .setBrokerId(2).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(true))
    allShuttingDown.replay(new RegisterBrokerRecord()
      .setBrokerId(3).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(true))
    when(metadataCache.currentImage()).thenReturn(allShuttingDown.apply(MetadataProvenance.EMPTY))

    assertFalse(metadataView.isClusterMaintenanceBroker(1))
    assertTrue(metadataView.isClusterMaintenanceBroker(2))
    assertFalse(metadataView.isClusterMaintenanceBroker(3))
  }

  @Test
  def testMaintenanceActiveGaugesTrackBrokerFailoverAndRecovery(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    val time = new MockTime()

    val twoBrokers = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
    twoBrokers.replay(new RegisterBrokerRecord()
      .setBrokerId(1).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(false))
    twoBrokers.replay(new RegisterBrokerRecord()
      .setBrokerId(2).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(false))
    when(metadataCache.currentImage()).thenReturn(twoBrokers.apply(MetadataProvenance.EMPTY))

    // Clear any stale gauges from earlier tests before registering broker 2's gauges.
    new FileCleanerMetrics(time, () => true).close()
    new TopicPurgerMetrics(time, () => true).close()
    val cleanerMetrics = new FileCleanerMetrics(time, () => metadataView.isClusterMaintenanceBroker(2))
    val purgerMetrics = new TopicPurgerMetrics(time, () => metadataView.isClusterMaintenanceBroker(2))
    try {
      def gaugeValue(typeName: String, metricName: String): Int = {
        val group = new KafkaMetricsGroup("io.aiven.inkless.delete", typeName)
        KafkaYammerMetrics.defaultRegistry().allMetrics().get(group.metricName(metricName, util.Map.of()))
          .asInstanceOf[Gauge[Int]].value()
      }

      // Broker 1 is alive and lowest, so broker 2 reports 0 on both gauges.
      assertEquals(0, gaugeValue("FileCleaner", "FileCleanerActive"))
      assertEquals(0, gaugeValue("TopicPurger", "TopicPurgerActive"))

      // Broker 1 fences (or disappears): broker 2's gauges immediately report 1.
      val broker1Gone = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
      broker1Gone.replay(new RegisterBrokerRecord()
        .setBrokerId(1).setIncarnationId(Uuid.randomUuid()).setFenced(true).setInControlledShutdown(false))
      broker1Gone.replay(new RegisterBrokerRecord()
        .setBrokerId(2).setIncarnationId(Uuid.randomUuid()).setFenced(false).setInControlledShutdown(false))
      when(metadataCache.currentImage()).thenReturn(broker1Gone.apply(MetadataProvenance.EMPTY))

      assertEquals(1, gaugeValue("FileCleaner", "FileCleanerActive"))
      assertEquals(1, gaugeValue("TopicPurger", "TopicPurgerActive"))

      // Broker 1 returns unfenced: broker 2's gauges drop back to 0.
      when(metadataCache.currentImage()).thenReturn(twoBrokers.apply(MetadataProvenance.EMPTY))
      assertEquals(0, gaugeValue("FileCleaner", "FileCleanerActive"))
      assertEquals(0, gaugeValue("TopicPurger", "TopicPurgerActive"))
    } finally {
      cleanerMetrics.close()
      purgerMetrics.close()
    }
  }

  @Test
  def testGetDisklessTopicPartitionsReadOneImageForAllTopics(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    val uuidA = Uuid.randomUuid()
    val uuidB = Uuid.randomUuid()
    stubTopicConfigs(metadataCache,
      configs = Map(
        "diskless-a" -> createTopicProps(diskless = Some("true")),
        "diskless-b" -> createTopicProps(diskless = Some("true"))),
      topics = Map("diskless-a" -> (uuidA, 1), "diskless-b" -> (uuidB, 1), "classic" -> (Uuid.randomUuid(), 1)))

    assertEquals(
      util.Set.of(new TopicIdPartition(uuidA, 0, "diskless-a"), new TopicIdPartition(uuidB, 0, "diskless-b")),
      metadataView.getDisklessTopicPartitions)
    verify(metadataCache, times(1)).currentImage()
    verifyNoMoreInteractions(metadataCache)
  }

  @Test
  def testGetConsolidatingDisklessTopicPartitionsEmptyWhenNoTopics(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache, configs = Map.empty)
    assertTrue(metadataView.getConsolidatingDisklessTopicPartitions.isEmpty)
  }

  @Test
  def testGetConsolidatingDisklessTopicPartitionsExcludesTopicsThatAreNotConsolidating(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache,
      configs = Map(
        "diskless-only" -> createTopicProps(diskless = Some("true")),
        "remote-only" -> createTopicProps(remoteStorageEnable = Some("true"))),
      topics = Map(
        "plain" -> (Uuid.randomUuid(), 1),
        "diskless-only" -> (Uuid.randomUuid(), 1),
        "remote-only" -> (Uuid.randomUuid(), 1)))

    assertTrue(metadataView.getConsolidatingDisklessTopicPartitions.isEmpty)
  }

  @Test
  def testGetConsolidatingDisklessTopicPartitionsReturnsTopicIdPartitionPerPartition(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    val uuidA = Uuid.randomUuid()
    val uuidB = Uuid.randomUuid()
    val consolidatingProps = createTopicProps(diskless = Some("true"), remoteStorageEnable = Some("true"))
    stubTopicConfigs(metadataCache,
      configs = Map("topic-a" -> consolidatingProps, "topic-b" -> consolidatingProps),
      topics = Map("topic-a" -> (uuidA, 2), "topic-b" -> (uuidB, 1)))

    val result = metadataView.getConsolidatingDisklessTopicPartitions

    assertEquals(3, result.size)
    assertTrue(result.contains(new TopicIdPartition(uuidA, 0, "topic-a")))
    assertTrue(result.contains(new TopicIdPartition(uuidA, 1, "topic-a")))
    assertTrue(result.contains(new TopicIdPartition(uuidB, 0, "topic-b")))
  }

  @Test
  def testGetConsolidatingDisklessTopicPartitionsListsTopicsFromImageNotFromConfigs(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache,
      configs = Map("deleted" -> createTopicProps(diskless = Some("true"), remoteStorageEnable = Some("true"))))

    assertTrue(metadataView.getConsolidatingDisklessTopicPartitions.isEmpty)
  }

  @Test
  def testGetDisklessReplicaCountCountsDisklessPartitionsWithTheBrokerInTheReplicas(): Unit = {
    val metadataCache = mock(classOf[KRaftMetadataCache])
    val metadataView = new InklessMetadataView(metadataCache, null)
    stubTopicConfigs(metadataCache,
      configs = Map("diskless-a" -> createTopicProps(diskless = Some("true")),
        "diskless-b" -> createTopicProps(diskless = Some("true")), "classic" -> createTopicProps(),
        "diskless-deleted" -> createTopicProps(diskless = Some("true"))),
      topics = Map("diskless-a" -> (Uuid.randomUuid(), 3), "diskless-b" -> (Uuid.randomUuid(), 2),
        "classic" -> (Uuid.randomUuid(), 2)),
      replicas = Map("diskless-a" -> util.List.of(1, 2), "diskless-b" -> util.List.of(2, 3),
        "classic" -> util.List.of(1, 2, 3)))

    assertEquals(3, metadataView.getDisklessReplicaCount(1))
    assertEquals(5, metadataView.getDisklessReplicaCount(2))
    assertEquals(2, metadataView.getDisklessReplicaCount(3))
    assertEquals(0, metadataView.getDisklessReplicaCount(4))
  }

  private def createTopicProps(diskless: Option[String] = None, remoteStorageEnable: Option[String] = None): Properties = {
    val props = new Properties()
    diskless.foreach(v => props.put(TopicConfig.DISKLESS_ENABLE_CONFIG, v))
    remoteStorageEnable.foreach(v => props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, v))
    props
  }

  // Wires cache.currentImage() to a real image holding the topic overrides,
  // and the topics as (topic ID, partition count).
  private def stubTopicConfigs(cache: KRaftMetadataCache,
                               configs: Map[String, Properties],
                               topics: Map[String, (Uuid, Int)] = Map.empty,
                               replicas: Map[String, util.List[Integer]] = Map.empty): Unit = {
    val delta = new MetadataDelta.Builder().setImage(MetadataImage.EMPTY).build()
    topics.foreach { case (topic, (topicId, partitionCount)) =>
      delta.replay(new TopicRecord().setName(topic).setTopicId(topicId))
      (0 until partitionCount).foreach { partitionId =>
        delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(partitionId)
          .setReplicas(replicas.getOrElse(topic, util.List.of(1))).setIsr(util.List.of(1)).setLeader(1).setLeaderEpoch(0))
      }
    }
    configs.foreach { case (topic, props) =>
      props.stringPropertyNames().forEach { key =>
        delta.replay(new ConfigRecord()
          .setResourceType(ConfigResource.Type.TOPIC.id)
          .setResourceName(topic)
          .setName(key)
          .setValue(props.getProperty(key)))
      }
    }
    when(cache.currentImage()).thenReturn(delta.apply(MetadataProvenance.EMPTY))
  }

  private def partitionRegistration(disklessLeaderEpoch: Option[Int] = None,
                                    seal: Option[Long] = None,
                                    classicPrefixInRemoteStorage: Boolean = false): PartitionRegistration = {
    val builder = new PartitionRegistration.Builder()
      .setReplicas(Array(1))
      .setDirectories(DirectoryId.unassignedArray(1))
      .setIsr(Array(1))
      .setLeader(1)
      .setLeaderRecoveryState(LeaderRecoveryState.RECOVERED)
      .setLeaderEpoch(3)
      .setPartitionEpoch(0)
    disklessLeaderEpoch.foreach(builder.setDisklessLeaderEpoch)
    seal.foreach(builder.setClassicToDisklessStartOffset)
    builder.setClassicPrefixInRemoteStorage(classicPrefixInRemoteStorage)
    builder.build()
  }

  // Wires metadataCache.currentImage().topics().getTopic(topic) -> topicImage holding the given partitions.
  private def stubImageTopic(topic: String, partitions: util.Map[Integer, PartitionRegistration]): Unit = {
    val image = mock(classOf[MetadataImage])
    val topicsImage = mock(classOf[TopicsImage])
    val topicImage = mock(classOf[TopicImage])
    when(metadataCache.currentImage()).thenReturn(image)
    when(image.topics()).thenReturn(topicsImage)
    when(topicsImage.getTopic(topic)).thenReturn(topicImage)
    when(topicImage.partitions()).thenReturn(partitions)
  }

  // Wires metadataCache.currentImage().topics().getTopic(topic) -> null (topic absent from the image).
  private def stubImageWithoutTopic(topic: String): Unit = {
    val image = mock(classOf[MetadataImage])
    val topicsImage = mock(classOf[TopicsImage])
    when(metadataCache.currentImage()).thenReturn(image)
    when(image.topics()).thenReturn(topicsImage)
    when(topicsImage.getTopic(topic)).thenReturn(null.asInstanceOf[TopicImage])
  }

  @Test
  def testGetDisklessLeaderEpochReturnsValueFromImage(): Unit = {
    val tp = new TopicPartition("switched", 0)
    stubImageTopic(tp.topic(), util.Map.of(Integer.valueOf(0), partitionRegistration(disklessLeaderEpoch = Some(7))))
    assertEquals(7, metadataView.getDisklessLeaderEpoch(tp))
  }

  @Test
  def testGetDisklessLeaderEpochReturnsSentinelWhenUnset(): Unit = {
    // Born-diskless / never-switched partition carries no diskless epoch.
    val tp = new TopicPartition("born-diskless", 0)
    stubImageTopic(tp.topic(), util.Map.of(Integer.valueOf(0), partitionRegistration()))
    assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, metadataView.getDisklessLeaderEpoch(tp))
  }

  @Test
  def testGetDisklessLeaderEpochReturnsSentinelWhenTopicMissing(): Unit = {
    val tp = new TopicPartition("missing", 0)
    stubImageWithoutTopic(tp.topic())
    assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, metadataView.getDisklessLeaderEpoch(tp))
  }

  @Test
  def testGetDisklessLeaderEpochReturnsSentinelWhenPartitionMissing(): Unit = {
    val tp = new TopicPartition("switched", 1)
    // Topic present, but only partition 0 exists in the image.
    stubImageTopic(tp.topic(), util.Map.of(Integer.valueOf(0), partitionRegistration(disklessLeaderEpoch = Some(7))))
    assertEquals(PartitionRegistration.NO_DISKLESS_LEADER_EPOCH, metadataView.getDisklessLeaderEpoch(tp))
  }

  @Test
  def testGetClassicToDisklessStartOffsetReturnsValueFromImage(): Unit = {
    val tp = new TopicPartition("switched", 0)
    stubImageTopic(tp.topic(), util.Map.of(Integer.valueOf(0), partitionRegistration(seal = Some(42L))))
    assertEquals(42L, metadataView.getClassicToDisklessStartOffset(tp))
  }

  @Test
  def testGetClassicToDisklessStartOffsetReturnsSentinelWhenTopicMissing(): Unit = {
    val tp = new TopicPartition("missing", 0)
    stubImageWithoutTopic(tp.topic())
    assertEquals(PartitionRegistration.NO_CLASSIC_TO_DISKLESS_START_OFFSET, metadataView.getClassicToDisklessStartOffset(tp))
  }

  @Test
  def testIsReplicaInIsrUsesImageState(): Unit = {
    val tp = new TopicPartition("switched", 0)
    stubImageTopic(tp.topic(), util.Map.of(Integer.valueOf(0), partitionRegistration()))
    assertTrue(metadataView.isReplicaInIsr(tp, 1))
    assertFalse(metadataView.isReplicaInIsr(tp, 2))
  }

  @Test
  def testIsReplicaInIsrReturnsFalseWhenTopicMissing(): Unit = {
    val tp = new TopicPartition("missing", 0)
    stubImageWithoutTopic(tp.topic())
    assertFalse(metadataView.isReplicaInIsr(tp, 1))
  }

  @Test
  def testSwitchPhasePredicatesFollowTheImage(): Unit = {
    val bornDiskless = new TopicPartition("switched", 0)
    val pending = new TopicPartition("switched", 1)
    val phaseOne = new TopicPartition("switched", 2)
    val phaseTwo = new TopicPartition("switched", 3)
    stubImageTopic("switched", util.Map.of(
      Integer.valueOf(0), partitionRegistration(),
      Integer.valueOf(1), partitionRegistration(seal = Some(PartitionRegistration.CLASSIC_TO_DISKLESS_SWITCH_PENDING)),
      Integer.valueOf(2), partitionRegistration(seal = Some(42L)),
      Integer.valueOf(3), partitionRegistration(seal = Some(42L), classicPrefixInRemoteStorage = true)))

    assertEquals(List(false, false, false, true),
      List(bornDiskless, pending, phaseOne, phaseTwo).map(metadataView.isClassicPrefixInRemoteStorage))
    assertEquals(List(false, false, true, false),
      List(bornDiskless, pending, phaseOne, phaseTwo).map(metadataView.isClassicPrefixWaitingForUpload))
    assertEquals(List(None, None, Some(42L), None),
      List(bornDiskless, pending, phaseOne, phaseTwo).map(metadataView.classicPrefixWaitingForUploadSeal))
    assertEquals(List(false, true, true, false),
      List(bornDiskless, pending, phaseOne, phaseTwo).map(tp =>
        metadataView.isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition)))
  }

  @Test
  def testGetLastClassicLeaderEpochReadsTheRecordedTagFromTheImage(): Unit = {
    val topicId = Uuid.randomUuid()
    val delta = new TopicsDelta(TopicsImage.EMPTY)
    delta.replay(new TopicRecord().setName("switched").setTopicId(topicId))
    Seq(0, 1).foreach { partitionId =>
      delta.replay(new PartitionRecord().setTopicId(topicId).setPartitionId(partitionId)
        .setReplicas(util.List.of(1, 2)).setIsr(util.List.of(1, 2)).setLeader(1).setLeaderEpoch(5))
    }
    val flag = new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0).setLeader(1)
    flag.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicToDisklessStartOffset(42L))
    flag.unknownTaggedFields().add(InitDisklessLogFields.encodeDisklessLeaderEpoch(5))
    flag.unknownTaggedFields().add(InitDisklessLogFields.encodeClassicPrefixInRemoteStorage())
    flag.unknownTaggedFields().add(InitDisklessLogFields.encodeLastClassicLeaderEpoch(3))
    delta.replay(flag)
    delta.replay(new PartitionChangeRecord().setTopicId(topicId).setPartitionId(0).setIsr(util.List.of(1)))
    val image = mock(classOf[MetadataImage])
    when(metadataCache.currentImage()).thenReturn(image)
    when(image.topics()).thenReturn(delta.apply())

    val recorded = new TopicPartition("switched", 0)
    assertEquals(3, metadataView.getLastClassicLeaderEpoch(recorded))
    assertEquals(5, metadataView.getDisklessLeaderEpoch(recorded))
    assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH,
      metadataView.getLastClassicLeaderEpoch(new TopicPartition("switched", 1)))
    assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH,
      metadataView.getLastClassicLeaderEpoch(new TopicPartition("switched", 2)))
    assertEquals(PartitionRegistration.NO_LAST_CLASSIC_LEADER_EPOCH,
      metadataView.getLastClassicLeaderEpoch(new TopicPartition("missing", 0)))
  }

  @Test
  def testSwitchPhasePredicatesAreFalseWhenTopicMissing(): Unit = {
    val tp = new TopicPartition("missing", 0)
    stubImageWithoutTopic(tp.topic())
    assertFalse(metadataView.isClassicPrefixInRemoteStorage(tp))
    assertFalse(metadataView.isClassicPrefixWaitingForUpload(tp))
    assertEquals(None, metadataView.classicPrefixWaitingForUploadSeal(tp))
    assertFalse(metadataView.isClassicPrefixOnlyOnLocalDisks(tp.topic, tp.partition))
  }

  @Nested
  class TopicConfigCacheTest {
    @Test
    def testGetTopicConfigCachesResult(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      when(configSupplier.get()).thenReturn(defaultConfig)
      when(metadataCache.topicConfig("test-topic")).thenReturn(new Properties())

      val first = metadataView.getTopicConfig("test-topic")
      val second = metadataView.getTopicConfig("test-topic")

      assertSame(first, second)
      // metadataCache.topicConfig should only be called once due to caching
      verify(metadataCache, times(1)).topicConfig("test-topic")
    }

    @Test
    def testUpdateTopicConfigRefreshesCachedEntry(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      when(configSupplier.get()).thenReturn(defaultConfig)
      when(metadataCache.topicConfig("test-topic")).thenReturn(new Properties())

      // Populate cache
      val original = metadataView.getTopicConfig("test-topic")
      assertEquals(86400000L, original.retentionMs)

      // Update with new topic overrides
      val overrides = new Properties()
      overrides.put(TopicConfig.RETENTION_MS_CONFIG, "3600000")
      metadataView.updateTopicConfig("test-topic", overrides)

      val updated = metadataView.getTopicConfig("test-topic")
      assertEquals(3600000L, updated.retentionMs)
    }

    @Test
    def testUpdateTopicConfigIgnoresUncachedTopic(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Update a topic that was never cached
      val overrides = new Properties()
      overrides.put(TopicConfig.RETENTION_MS_CONFIG, "3600000")
      metadataView.updateTopicConfig("unknown-topic", overrides)

      // Should not create a cache entry (computeIfPresent semantics)
      when(metadataCache.topicConfig("unknown-topic")).thenReturn(new Properties())
      metadataView.getTopicConfig("unknown-topic")
      // metadataCache.topicConfig is called, proving the topic wasn't pre-cached by updateTopicConfig
      verify(metadataCache, times(1)).topicConfig("unknown-topic")
    }

    @Test
    def testRemoveTopicConfigEvictsCachedEntry(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      when(configSupplier.get()).thenReturn(defaultConfig)
      when(metadataCache.topicConfig("test-topic")).thenReturn(new Properties())

      // Populate cache
      metadataView.getTopicConfig("test-topic")
      verify(metadataCache, times(1)).topicConfig("test-topic")

      // Remove
      metadataView.removeTopicConfig("test-topic")

      // Next access should re-query metadataCache
      metadataView.getTopicConfig("test-topic")
      verify(metadataCache, times(2)).topicConfig("test-topic")
    }

    @Test
    def testRemoveTopicConfigForUncachedTopicIsNoOp(): Unit = {
      // Should not throw
      metadataView.removeTopicConfig("nonexistent-topic")
    }

    @Test
    def testReconfigureDefaultLogConfigPreservesTopicOverrides(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      defaultConfig.put(TopicConfig.RETENTION_BYTES_CONFIG, "1073741824")
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Populate cache with a topic that has overrides
      val topicOverrides = new Properties()
      topicOverrides.put(TopicConfig.RETENTION_MS_CONFIG, "604800000") // 7 days override
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)
      metadataView.getTopicConfig("test-topic")

      // Simulate dynamic config update: supplier now returns new defaults (volatile write happens before reconfigure)
      val newDefaults = new util.HashMap[String, Object]()
      newDefaults.put(TopicConfig.RETENTION_MS_CONFIG, "172800000") // 2 days
      newDefaults.put(TopicConfig.RETENTION_BYTES_CONFIG, "536870912") // 512 MB
      when(configSupplier.get()).thenReturn(newDefaults)
      metadataView.reconfigureDefaultLogConfig()

      val reconfigured = metadataView.getTopicConfig("test-topic")
      // Topic override for retention.ms should be preserved
      assertEquals(604800000L, reconfigured.retentionMs)
      // Broker default for retention.bytes should be updated
      assertEquals(536870912L, reconfigured.retentionSize)
    }

    @Test
    def testReconfigureDefaultLogConfigUpdatesTopicsWithNoOverrides(): Unit = {
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      when(configSupplier.get()).thenReturn(defaultConfig)
      when(metadataCache.topicConfig("test-topic")).thenReturn(new Properties())

      // Populate cache with topic using only defaults
      val original = metadataView.getTopicConfig("test-topic")
      assertEquals(86400000L, original.retentionMs)

      // Simulate dynamic config update: supplier now returns new defaults
      val newDefaults = new util.HashMap[String, Object]()
      newDefaults.put(TopicConfig.RETENTION_MS_CONFIG, "172800000")
      when(configSupplier.get()).thenReturn(newDefaults)
      metadataView.reconfigureDefaultLogConfig()

      val reconfigured = metadataView.getTopicConfig("test-topic")
      assertEquals(172800000L, reconfigured.retentionMs)
    }
  }

  @Nested
  class GetTopicConfigTest {
    @Test
    def testMergesDefaultConfigsWithTopicOverrides(): Unit = {
      // Setup default configs
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000") // 1 day
      defaultConfig.put(TopicConfig.RETENTION_BYTES_CONFIG, "1073741824") // 1 GB
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Setup topic-specific overrides
      val topicOverrides = new Properties()
      topicOverrides.put(TopicConfig.RETENTION_MS_CONFIG, "604800000") // 7 days - overrides default
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)

      // Call the method under test
      val logConfig = metadataView.getTopicConfig("test-topic")

      // Verify topic override takes precedence
      assertEquals(604800000L, logConfig.retentionMs)
      // Verify default is used when no override exists
      assertEquals(1073741824L, logConfig.retentionSize)
    }

    @Test
    def testTopicOverridesCompletelyReplaceDefaults(): Unit = {
      // Setup default configs
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      defaultConfig.put(TopicConfig.RETENTION_BYTES_CONFIG, "1073741824")
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Setup topic-specific overrides for both configs
      val topicOverrides = new Properties()
      topicOverrides.put(TopicConfig.RETENTION_MS_CONFIG, "3600000") // 1 hour
      topicOverrides.put(TopicConfig.RETENTION_BYTES_CONFIG, "536870912") // 512 MB
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)

      // Call the method under test
      val logConfig = metadataView.getTopicConfig("test-topic")

      // Verify both values are from topic overrides
      assertEquals(3600000L, logConfig.retentionMs)
      assertEquals(536870912L, logConfig.retentionSize)
    }

    @Test
    def testEmptyTopicConfigUsesDefaults(): Unit = {
      // Setup default configs
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      defaultConfig.put(TopicConfig.RETENTION_BYTES_CONFIG, "1073741824")
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Setup empty topic overrides
      val topicOverrides = new Properties()
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)

      // Call the method under test
      val logConfig = metadataView.getTopicConfig("test-topic")

      // Verify default values are used
      assertEquals(86400000L, logConfig.retentionMs)
      assertEquals(1073741824L, logConfig.retentionSize)
    }

    @Test
    def testNullValuesInDefaultConfigAreFiltered(): Unit = {
      // Setup default configs with null values
      val defaultConfig = new util.HashMap[String, Object]()
      defaultConfig.put(TopicConfig.RETENTION_MS_CONFIG, "86400000")
      defaultConfig.put(TopicConfig.RETENTION_BYTES_CONFIG, null) // null value should be filtered
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Setup empty topic overrides
      val topicOverrides = new Properties()
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)

      // Call the method under test - should not throw due to null filtering
      val logConfig = metadataView.getTopicConfig("test-topic")

      // Verify the non-null default is applied
      assertEquals(86400000L, logConfig.retentionMs)
      // Verify the LogConfig default (-1) is used for the filtered null value
      assertEquals(-1L, logConfig.retentionSize)
    }

    @Test
    def testEmptyDefaultConfigWithTopicOverrides(): Unit = {
      // Setup empty default configs
      val defaultConfig = new util.HashMap[String, Object]()
      when(configSupplier.get()).thenReturn(defaultConfig)

      // Setup topic-specific overrides
      val topicOverrides = new Properties()
      topicOverrides.put(TopicConfig.RETENTION_MS_CONFIG, "7200000") // 2 hours
      when(metadataCache.topicConfig("test-topic")).thenReturn(topicOverrides)

      // Call the method under test
      val logConfig = metadataView.getTopicConfig("test-topic")

      // Verify topic override is applied
      assertEquals(7200000L, logConfig.retentionMs)
    }
  }

}
