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

package kafka.log

import kafka.server.KafkaConfig
import kafka.utils.TestUtils
import org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM
import org.apache.kafka.common.config.ConfigDef.Type.INT
import org.apache.kafka.common.config.{ConfigException, SslConfigs, TopicConfig}
import org.apache.kafka.common.errors.InvalidConfigurationException
import org.apache.kafka.common.record.internal.Records
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.Test

import java.util
import java.util.Properties
import org.apache.kafka.server.config.ServerLogConfigs
import org.apache.kafka.server.config.ServerConfigs
import org.apache.kafka.server.log.remote.storage.RemoteLogManagerConfig
import org.apache.kafka.storage.internals.log.{LogConfig, ThrottledReplicaListValidator}
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

/**
 * Topic type transition matrix (consolidation enabled):
 *
 * Topic types:
 *   CLASSIC  (diskless.enable=false, remote.storage.enable=false) — local-only storage
 *   TIERED   (diskless.enable=false, remote.storage.enable=true)  — tiered storage
 *   DISKLESS (diskless.enable=true, remote.storage.enable=true)   — diskless with remote storage
 * Forbidden state: diskless.enable=true, remote.storage.enable=false
 *
 * Creation:
 *   diskless.enable=true, no remote.storage.enable          → VALID (controller auto-enables)
 *   diskless.enable=true, remote.storage.enable=true        → VALID
 *   diskless.enable=true, remote.storage.enable=false       → REJECTED (mutual exclusion)
 *
 * Alter (allow-from-classic + consolidation):
 *   CLASSIC → DISKLESS (diskless.enable=true, remote.storage.enable=true)   → VALID (switch)
 *   CLASSIC → DISKLESS (diskless.enable=true, no remote.storage.enable)     → VALID (controller auto-enables)
 *   CLASSIC (remote.storage.enable=false) → DISKLESS (diskless.enable=true) → REJECTED (mutual exclusion)
 *   TIERED → DISKLESS (diskless.enable=true, remote.storage.enable=true)    → VALID (switch)
 *   DISKLESS → set remote.storage.enable=false                              → REJECTED (mutual exclusion)
 *   DISKLESS → set diskless.enable=false                                    → REJECTED (unsupported)
 *   DISKLESS → set remote.log.copy.disable=true                             → REJECTED (WAL pruning requires remote copies)
 *   DISKLESS with remote.log.copy.disable=true already → other alter        → VALID (grandfathered)
 *   DISKLESS → delete remote.log.copy.disable                               → VALID
 *
 * See also: DisklessAndRemoteStorageConfigsTest (integration-level equivalent)
 */
class LogConfigTest {

  @Test
  def testKafkaConfigToProps(): Unit = {
    val millisInHour = 60L * 60L * 1000L
    val millisInDay = 24L * millisInHour
    val bytesInGB: Long = 1024 * 1024 * 1024
    val kafkaProps = TestUtils.createBrokerConfig(nodeId = 0)
    kafkaProps.put(ServerLogConfigs.LOG_ROLL_TIME_HOURS_CONFIG, "2")
    kafkaProps.put(ServerLogConfigs.LOG_ROLL_TIME_JITTER_HOURS_CONFIG, "2")
    kafkaProps.put(ServerLogConfigs.LOG_RETENTION_TIME_HOURS_CONFIG, "960") // 40 days
    kafkaProps.put(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_MS_PROP, "2592000000") // 30 days
    kafkaProps.put(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_BYTES_PROP, "4294967296") // 4 GB

    val logProps = KafkaConfig.fromProps(kafkaProps).extractLogConfigMap
    assertEquals(2 * millisInHour, logProps.get(TopicConfig.SEGMENT_MS_CONFIG))
    assertEquals(2 * millisInHour, logProps.get(TopicConfig.SEGMENT_JITTER_MS_CONFIG))
    assertEquals(40 * millisInDay, logProps.get(TopicConfig.RETENTION_MS_CONFIG))
    assertEquals(30 * millisInDay, logProps.get(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG))
    assertEquals(4 * bytesInGB, logProps.get(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG))
  }

  @Test
  def testFromPropsInvalid(): Unit = {
    LogConfig.configNames.forEach(name => name match {
      case TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG => assertPropertyInvalid(name, "not a boolean")
      case TopicConfig.RETENTION_BYTES_CONFIG => assertPropertyInvalid(name, "not_a_number")
      case TopicConfig.RETENTION_MS_CONFIG => assertPropertyInvalid(name, "not_a_number")
      case TopicConfig.CLEANUP_POLICY_CONFIG => assertPropertyInvalid(name, "true", "foobar")
      case TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG => assertPropertyInvalid(name, "not_a_number", "-0.1", "1.2")
      case TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG => assertPropertyInvalid(name, "not_a_number", "0", "-1")
      case TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG => assertPropertyInvalid(name, "not_a_boolean")
      case TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG => assertPropertyInvalid(name, "not_a_number", "-3")
      case TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG => assertPropertyInvalid(name, "not_a_number", "-3")
      case TopicConfig.COMPRESSION_GZIP_LEVEL_CONFIG => assertPropertyInvalid(name, "not_a_number", "-2")
      case TopicConfig.COMPRESSION_LZ4_LEVEL_CONFIG => assertPropertyInvalid(name, "not_a_number", "-1")
      case TopicConfig.COMPRESSION_ZSTD_LEVEL_CONFIG => assertPropertyInvalid(name, "not_a_number", "-0.1")
      case TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG => assertPropertyInvalid(name, "not_a_number", "remove", "0")
      case TopicConfig.REMOTE_LOG_DELETE_ON_DISABLE_CONFIG => assertPropertyInvalid(name, "not_a_number", "remove", "0")
      case TopicConfig.REMOTE_COPY_LAG_MS_CONFIG => assertPropertyInvalid(name, "not_a_number", "-2")
      case TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG => assertPropertyInvalid(name, "not_a_number", "-2")
      case TopicConfig.ERRORS_DEADLETTERQUEUE_GROUP_ENABLE_CONFIG => assertPropertyInvalid(name, "not_a_boolean")
      case LogConfig.INTERNAL_SEGMENT_BYTES_CONFIG => // no op

      case _ => assertPropertyInvalid(name, "not_a_number", "-1")
    })
  }

  @Test
  def testMaxDecompressedMessageBytesProps(): Unit = {
    // Default is the unlimited sentinel, so the limit is a no-op until an operator opts in.
    assertEquals(Records.SOFT_MAX_ARRAY_LENGTH, LogConfig.DEFAULT_MAX_DECOMPRESSED_MESSAGE_BYTES)
    assertEquals(Records.SOFT_MAX_ARRAY_LENGTH,
      new LogConfig(new Properties()).maxDecompressedMessageBytes())

    val props = new Properties()
    props.put(TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG, "1000")
    assertEquals(1000, new LogConfig(props).maxDecompressedMessageBytes())

    // Values outside [1, SOFT_MAX_ARRAY_LENGTH] are rejected; the upper bound guarantees a validated
    // config can never weaken the pre-allocation array-length guard in the record decoders.
    for (invalid <- Seq("0", Int.MaxValue.toString)) {
      val invalidProps = new Properties()
      invalidProps.put(TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG, invalid)
      assertThrows(classOf[ConfigException], () => new LogConfig(invalidProps))
    }
  }

  @Test
  def testInvalidCompactionLagConfig(): Unit = {
    val props = new util.HashMap[String, String]
    props.put(TopicConfig.MAX_COMPACTION_LAG_MS_CONFIG, "100")
    props.put(TopicConfig.MIN_COMPACTION_LAG_MS_CONFIG, "200")
    assertThrows(classOf[Exception], () => LogConfig.validate(props))
  }

  @Test
  def shouldValidateThrottledReplicasConfig(): Unit = {
    assertTrue(isValid("*"))
    assertTrue(isValid("* "))
    assertTrue(isValid(""))
    assertTrue(isValid(" "))
    assertTrue(isValid("100:10"))
    assertTrue(isValid("100:10,12:10"))
    assertTrue(isValid("100:10,12:10,15:1"))
    assertTrue(isValid("100:10,12:10,15:1  "))
    assertTrue(isValid("100:0,"))

    assertFalse(isValid("100"))
    assertFalse(isValid("100:"))
    assertFalse(isValid("100:0,10"))
    assertFalse(isValid("100:0,10:"))
    assertFalse(isValid("100:0,10:   "))
    assertFalse(isValid("100 :0,10:   "))
    assertFalse(isValid("100: 0,10:   "))
    assertFalse(isValid("100:0,10 :   "))
    assertFalse(isValid("*,100:10"))
    assertFalse(isValid("* ,100:10"))
  }

  /* Sanity check that toHtmlTable produces one of the expected configs */
  @Test
  def testToHtmlTable(): Unit = {
    val html = LogConfig.configDefCopy.toHtmlTable
    val expectedConfig = "<td>file.delete.delay.ms</td>"
    assertTrue(html.contains(expectedConfig), s"Could not find `$expectedConfig` in:\n $html")
  }

  /* Sanity check that toHtml produces one of the expected configs */
  @Test
  def testToHtml(): Unit = {
    val html = LogConfig.configDefCopy.toHtml(4, (key: String) => "prefix_" + key, util.Map.of)
    val expectedConfig = "<h4><a id=\"file.delete.delay.ms\"></a><a id=\"prefix_file.delete.delay.ms\" href=\"#prefix_file.delete.delay.ms\">file.delete.delay.ms</a></h4>"
    assertTrue(html.contains(expectedConfig), s"Could not find `$expectedConfig` in:\n $html")
  }

  /* Sanity check that toEnrichedRst produces one of the expected configs */
  @Test
  def testToEnrichedRst(): Unit = {
    val rst = LogConfig.configDefCopy.toEnrichedRst
    val expectedConfig = "``file.delete.delay.ms``"
    assertTrue(rst.contains(expectedConfig), s"Could not find `$expectedConfig` in:\n $rst")
  }

  /* Sanity check that toEnrichedRst produces one of the expected configs */
  @Test
  def testToRst(): Unit = {
    val rst = LogConfig.configDefCopy.toRst
    val expectedConfig = "``file.delete.delay.ms``"
    assertTrue(rst.contains(expectedConfig), s"Could not find `$expectedConfig` in:\n $rst")
  }

  @Test
  def testGetConfigValue(): Unit = {
    // Add a config that doesn't set the `serverDefaultConfigName`
    val configDef = LogConfig.configDefCopy
    val configNameWithNoServerMapping = "log.foo"
    configDef.define(configNameWithNoServerMapping, INT, 1, MEDIUM, s"$configNameWithNoServerMapping doc")

    val deleteDelayKey = configDef.configKeys.get(TopicConfig.FILE_DELETE_DELAY_MS_CONFIG)
    val deleteDelayServerDefault = configDef.getConfigValue(deleteDelayKey, LogConfig.SERVER_DEFAULT_HEADER_NAME)
    assertEquals(ServerLogConfigs.LOG_DELETE_DELAY_MS_CONFIG, deleteDelayServerDefault)

    val keyWithNoServerMapping = configDef.configKeys.get(configNameWithNoServerMapping)
    val nullServerDefault = configDef.getConfigValue(keyWithNoServerMapping, LogConfig.SERVER_DEFAULT_HEADER_NAME)
    assertNull(nullServerDefault)
  }

  @Test
  def testOverriddenConfigsAsLoggableString(): Unit = {
    val kafkaProps = TestUtils.createBrokerConfig(nodeId = 0)
    kafkaProps.put("unknown.broker.password.config", "aaaaa")
    kafkaProps.put(ServerLogConfigs.LOG_RETENTION_BYTES_CONFIG, "50")
    kafkaProps.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, "somekeypassword")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)
    val topicOverrides = new Properties
    // Only set as a topic config
    topicOverrides.setProperty(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "2")
    // Overrides value from broker config
    topicOverrides.setProperty(TopicConfig.RETENTION_BYTES_CONFIG, "100")
    // Unknown topic config, but known broker config
    topicOverrides.setProperty(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "sometrustpasswrd")
    // Unknown config
    topicOverrides.setProperty("unknown.topic.password.config", "bbbb")
    // We don't currently have any sensitive topic configs, if we add them, we should set one here
    val logConfig = LogConfig.fromProps(kafkaConfig.extractLogConfigMap, topicOverrides)
    assertEquals("{min.insync.replicas=2, retention.bytes=100, ssl.truststore.password=(redacted), unknown.topic.password.config=(redacted)}",
      logConfig.overriddenConfigsAsLoggableString)
  }

  private def isValid(configValue: String): Boolean = {
    try {
      ThrottledReplicaListValidator.ensureValidString("", configValue)
      true
    } catch {
      case _: ConfigException => false
    }
  }

  private def assertPropertyInvalid(name: String, values: AnyRef*): Unit = {
    values.foreach(value => {
      val props = new Properties
      props.setProperty(name, value.toString)
      assertThrows(classOf[Exception], () => new LogConfig(props), () => s"Property $name should not allow $value")
    })
  }

  @Test
  def testLocalLogRetentionDerivedProps(): Unit = {
    val props = new Properties()
    val retentionBytes = 1024
    val retentionMs = 1000L
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, retentionBytes.toString)
    props.put(TopicConfig.RETENTION_MS_CONFIG, retentionMs.toString)
    val logConfig = new LogConfig(props)

    assertEquals(retentionMs, logConfig.localRetentionMs)
    assertEquals(retentionBytes, logConfig.localRetentionBytes)
  }

  @Test
  def testLocalLogRetentionDerivedDefaultProps(): Unit = {
    val logConfig = new LogConfig(new Properties())

    // Local retention defaults are derived from retention properties which can be default or custom.
    assertEquals(LogConfig.DEFAULT_RETENTION_MS, logConfig.localRetentionMs)
    assertEquals(ServerLogConfigs.LOG_RETENTION_BYTES_DEFAULT, logConfig.localRetentionBytes)
  }

  @Test
  def testLocalLogRetentionProps(): Unit = {
    val props = new Properties()
    val localRetentionMs = 500
    val localRetentionBytes = 1000
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, 2000.toString)
    props.put(TopicConfig.RETENTION_MS_CONFIG, 1000.toString)

    props.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, localRetentionMs.toString)
    props.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, localRetentionBytes.toString)
    val logConfig = new LogConfig(props)

    assertEquals(localRetentionMs, logConfig.localRetentionMs)
    assertEquals(localRetentionBytes, logConfig.localRetentionBytes)
  }

  @Test
  def testInvalidLocalLogRetentionProps(): Unit = {
    // Check for invalid localRetentionMs, < -2
    doTestInvalidLocalLogRetentionProps(-3, 10, 2, 500L)

    // Check for invalid localRetentionBytes < -2
    doTestInvalidLocalLogRetentionProps(500L, -3, 2, 1000L)

    // Check for invalid case of localRetentionMs > retentionMs
    doTestInvalidLocalLogRetentionProps(2000L, 2, 100, 1000L)

    // Check for invalid case of localRetentionBytes > retentionBytes
    doTestInvalidLocalLogRetentionProps(500L, 200, 100, 1000L)

    // Check for invalid case of localRetentionMs (-1 viz unlimited) > retentionMs,
    doTestInvalidLocalLogRetentionProps(-1, 200, 100, 1000L)

    // Check for invalid case of localRetentionBytes(-1 viz unlimited) > retentionBytes
    doTestInvalidLocalLogRetentionProps(2000L, -1, 100, 1000L)
  }

  @Test
  def testInvalidRemoteCopyLagMsWhenGreaterThanEffectiveLocalRetentionMs(): Unit = {
    val props = new util.HashMap[String, String]()
    props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    props.put(TopicConfig.RETENTION_MS_CONFIG, "1000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, "-2")
    props.put(TopicConfig.REMOTE_COPY_LAG_MS_CONFIG, "1001")

    val exception = assertThrows(classOf[ConfigException], () => validateTopicLogConfig(props))
    assertTrue(exception.getMessage.contains(TopicConfig.REMOTE_COPY_LAG_MS_CONFIG))
  }

  @Test
  def testInvalidRemoteCopyLagBytesWhenGreaterThanEffectiveLocalRetentionBytes(): Unit = {
    val props = new util.HashMap[String, String]()
    props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, "1000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, "-2")
    props.put(TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG, "1001")

    val exception = assertThrows(classOf[ConfigException], () => validateTopicLogConfig(props))
    assertTrue(exception.getMessage.contains(TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG))
  }

  @Test
  def testValidRemoteCopyLagWhenBothLagChecksAreDisabled(): Unit = {
    val props = new util.HashMap[String, String]()
    props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    props.put(TopicConfig.RETENTION_MS_CONFIG, "1000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, "-2")
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, "1000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, "-2")
    props.put(TopicConfig.REMOTE_COPY_LAG_MS_CONFIG, "0")
    props.put(TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG, "0")

    validateTopicLogConfig(props)
  }

  @Test
  def testValidRemoteCopyLagMinusOneResolvesToLocalRetention(): Unit = {
    val props = new util.HashMap[String, String]()
    props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    props.put(TopicConfig.RETENTION_MS_CONFIG, "1000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, "900")
    props.put(TopicConfig.REMOTE_COPY_LAG_MS_CONFIG, "-1")
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, "2000")
    props.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, "1800")
    props.put(TopicConfig.REMOTE_COPY_LAG_BYTES_CONFIG, "-1")

    validateTopicLogConfig(props)
  }

  private def validateTopicLogConfig(props: util.Map[String, String]): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)
    LogConfig.validate(util.Map.of, props, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
  }

  private def doTestInvalidLocalLogRetentionProps(localRetentionMs: Long,
                                                  localRetentionBytes: Int,
                                                  retentionBytes: Int,
                                                  retentionMs: Long) = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    val props = new util.HashMap[String, String]()
    props.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    props.put(TopicConfig.RETENTION_BYTES_CONFIG, retentionBytes.toString)
    props.put(TopicConfig.RETENTION_MS_CONFIG, retentionMs.toString)

    props.put(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG, localRetentionMs.toString)
    props.put(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG, localRetentionBytes.toString)
    assertThrows(classOf[ConfigException],
      () => LogConfig.validate(util.Map.of, props, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
  }

  @Test
  def testEnableRemoteLogStorageCleanupPolicy(): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)
    val logProps = new util.HashMap[String, String]()
    def validateCleanupPolicy(): Unit = {
      LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    }
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    validateCleanupPolicy()
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
    assertThrows(classOf[ConfigException], () => validateCleanupPolicy())
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, "delete,compact")
    assertThrows(classOf[ConfigException], () => validateCleanupPolicy())
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, "compact,delete")
    assertThrows(classOf[ConfigException], () => validateCleanupPolicy())
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, "delete,delete,delete")
    validateCleanupPolicy()
    logProps.put(TopicConfig.CLEANUP_POLICY_CONFIG, "")
    validateCleanupPolicy()
  }

  @ParameterizedTest(name = "testEnableRemoteLogStorage with sysRemoteStorageEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testEnableRemoteLogStorage(sysRemoteStorageEnabled: Boolean): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, sysRemoteStorageEnabled.toString)
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    val logProps = new util.HashMap[String, String]()
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    if (sysRemoteStorageEnabled) {
      LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    } else {
      val message = assertThrows(classOf[ConfigException],
        () => LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
      assertTrue(message.getMessage.contains("Tiered Storage functionality is disabled in the broker"))
    }
  }

  @ParameterizedTest(name = "testDisableRemoteLogStorage with wasRemoteStorageEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testDisableRemoteLogStorage(wasRemoteStorageEnabled: Boolean): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    val logProps = new util.HashMap[String, String]()
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    if (wasRemoteStorageEnabled) {
      val message = assertThrows(classOf[InvalidConfigurationException],
        () => LogConfig.validate(util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"),
          logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
      assertTrue(message.getMessage.contains("It is invalid to disable remote storage without deleting remote data. " +
        "If you want to keep the remote data and turn to read only, please set `remote.storage.enable=true,remote.log.copy.disable=true`. " +
        "If you want to disable remote storage and delete all remote data, please set `remote.storage.enable=false,remote.log.delete.on.disable=true`."))


      // It should be able to disable the remote log storage when delete on disable is set to true
      logProps.put(TopicConfig.REMOTE_LOG_DELETE_ON_DISABLE_CONFIG, "true")
      LogConfig.validate(util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"),
        logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    } else {
      LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
      LogConfig.validate(util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false"), logProps,
        kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    }
  }

  @ParameterizedTest(name = "testTopicCreationWithInvalidRetentionTime with sysRemoteStorageEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testTopicCreationWithInvalidRetentionTime(sysRemoteStorageEnabled: Boolean): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, sysRemoteStorageEnabled.toString)
    kafkaProps.put(ServerLogConfigs.LOG_RETENTION_TIME_MILLIS_CONFIG, "1000")
    kafkaProps.put(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_MS_PROP, "900")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    // Topic local log retention time inherited from Broker is greater than the topic's complete log retention time
    val logProps = new util.HashMap[String, String]()
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, sysRemoteStorageEnabled.toString)
    logProps.put(TopicConfig.RETENTION_MS_CONFIG, "500")
    if (sysRemoteStorageEnabled) {
      val message = assertThrows(classOf[ConfigException],
        () => LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap,
          kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
      assertTrue(message.getMessage.contains(TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG))
    } else {
      LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap,
        kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    }
  }

  @ParameterizedTest(name = "testTopicCreationWithInvalidRetentionSize with sysRemoteStorageEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testTopicCreationWithInvalidRetentionSize(sysRemoteStorageEnabled: Boolean): Unit = {
    val props = TestUtils.createDummyBrokerConfig()
    props.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, sysRemoteStorageEnabled.toString)
    props.put(ServerLogConfigs.LOG_RETENTION_BYTES_CONFIG, "1024")
    props.put(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_BYTES_PROP, "512")
    val kafkaConfig = KafkaConfig.fromProps(props)

    // Topic local retention size inherited from Broker is greater than the topic's complete log retention size
    val logProps = new util.HashMap[String, String]()
    logProps.put(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, sysRemoteStorageEnabled.toString)
    logProps.put(TopicConfig.RETENTION_BYTES_CONFIG, "128")
    if (sysRemoteStorageEnabled) {
      val message = assertThrows(classOf[ConfigException],
        () => LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap,
          kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
      assertTrue(message.getMessage.contains(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG))
    } else {
      LogConfig.validate(util.Map.of, logProps, kafkaConfig.extractLogConfigMap,
        kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    }
  }

  @ParameterizedTest(name = "testValidateBrokerLogConfigs with sysRemoteStorageEnabled: {0}")
  @ValueSource(booleans = Array(true, false))
  def testValidateBrokerLogConfigs(sysRemoteStorageEnabled: Boolean): Unit = {
    val props = TestUtils.createDummyBrokerConfig()
    props.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, sysRemoteStorageEnabled.toString)
    props.put(ServerLogConfigs.LOG_RETENTION_BYTES_CONFIG, "1024")
    props.put(RemoteLogManagerConfig.LOG_LOCAL_RETENTION_BYTES_PROP, "2048")
    val kafkaConfig = KafkaConfig.fromProps(props)

    if (sysRemoteStorageEnabled) {
      val message = assertThrows(classOf[ConfigException],
        () => LogConfig.validateBrokerLogConfigValues(kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled))
      assertTrue(message.getMessage.contains(TopicConfig.LOCAL_LOG_RETENTION_BYTES_CONFIG))
    } else {
      LogConfig.validateBrokerLogConfigValues(kafkaConfig.extractLogConfigMap, kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled)
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testValidRemoteLogCopyDisabled(copyDisabled: Boolean): Unit = {
    val logProps = new util.HashMap[String, String]
    logProps.put(TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG, copyDisabled.toString)
    LogConfig.validate(logProps)
  }

  @ParameterizedTest
  @ValueSource(booleans = Array(true, false))
  def testValidRemoteLogDeleteOnDisable(deleteOnDisable: Boolean): Unit = {
    val logProps = new util.HashMap[String, String]
    logProps.put(TopicConfig.REMOTE_LOG_DELETE_ON_DISABLE_CONFIG, deleteOnDisable.toString)
    LogConfig.validate(logProps)
  }

  @Test
  def testDisklessAndRemoteStorageAtCreation(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val noExisting: util.Map[String, String] = util.Map.of()
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."

    // Allowed to set diskless.enable=true at creation
    assertValid(noExisting, topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true"), kafkaConfig)

    // Allowed to set remote.storage.enable=true at creation
    assertValid(noExisting, topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"), kafkaConfig)

    // NOT Allowed to set diskless.enable=false and remote.storage.enable=false at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"),
      mutualExclusionError,
      kafkaConfig)

    // NOT Allowed to set diskless.enable=false and remote.storage.enable=true at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      mutualExclusionError,
      kafkaConfig)

    // NOT Allowed to set diskless.enable=true and remote.storage.enable=false at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"),
      mutualExclusionError,
      kafkaConfig)

    // NOT Allowed to set diskless.enable=true and remote.storage.enable=true at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      mutualExclusionError,
      kafkaConfig)
  }

  @ParameterizedTest(name = "testDisklessExplicitConfigRejectedWhenSystemDisabled with value: {0}")
  @ValueSource(booleans = Array(true, false))
  def testDisklessExplicitConfigRejectedWhenSystemDisabled(disklessEnableValue: Boolean): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(ServerConfigs.DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG, "false")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    val ex = assertThrows(classOf[InvalidConfigurationException],
      () => LogConfig.validate(
        util.Map.of[String, String](),
        topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> disklessEnableValue.toString),
        kafkaConfig.extractLogConfigMap,
        kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled,
        kafkaConfig.disklessAllowFromClassicEnabled,
        kafkaConfig.disklessStorageSystemEnabled,
        kafkaConfig.disklessRemoteStorageConsolidationEnabled
      ))
    assertEquals("It is invalid to set diskless.enable if diskless storage system is not enabled.",
      ex.getMessage)
  }

  @ParameterizedTest(name = "testDisklessRemoteStorageConsolidation with value: {0}")
  @ValueSource(booleans = Array(true, false))
  def testDisklessRemoteStorageConsolidation(remoteStorageConsolidationEnabled: Boolean): Unit = {
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    kafkaProps.put(ServerConfigs.DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG, "true")
    kafkaProps.put(ServerConfigs.DISKLESS_MANAGED_REPLICAS_ENABLE_CONFIG, "true")
    kafkaProps.put(ServerConfigs.DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_CONFIG, remoteStorageConsolidationEnabled)
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    if (!remoteStorageConsolidationEnabled) {
      val ex = assertThrows(classOf[InvalidConfigurationException],
        () => LogConfig.validate(
          util.Map.of[String, String](),
          topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
            TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
          kafkaConfig.extractLogConfigMap,
          kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled,
          kafkaConfig.disklessAllowFromClassicEnabled,
          kafkaConfig.disklessStorageSystemEnabled,
          kafkaConfig.disklessRemoteStorageConsolidationEnabled
        ))
      assertEquals("It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation.",
        ex.getMessage)
    } else {
      LogConfig.validate(
        util.Map.of[String, String](),
        topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
          TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
        kafkaConfig.extractLogConfigMap,
        kafkaConfig.remoteLogManagerConfig.isRemoteStorageSystemEnabled,
        kafkaConfig.disklessAllowFromClassicEnabled,
        kafkaConfig.disklessStorageSystemEnabled,
        kafkaConfig.disklessRemoteStorageConsolidationEnabled
      )
    }
  }

  @Test
  def testConsolidatingDisklessTopicRejectsRemoteLogCopyDisable(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val noExisting: util.Map[String, String] = util.Map.of()
    val copyDisabledError =
      "Consolidating diskless topics require `remote.log.copy.disable=false` because WAL pruning requires remote copies."

    // Explicit born-consolidated topic.
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      copyDisabledError, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // The controller auto-enables remote storage after validating a born-diskless topic.
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      copyDisabledError, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // A missing topic-level diskless.enable is not the broker default. A read-only tiered topic
    // stays non-consolidating when log.diskless.enable=true, so an alter is allowed.
    val defaultDisklessProps = TestUtils.createDummyBrokerConfig()
    defaultDisklessProps.put(ServerLogConfigs.DISKLESS_ENABLE_CONFIG, "true")
    defaultDisklessProps.put(ServerConfigs.DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG, "true")
    val defaultDisklessKafkaConfig = KafkaConfig.fromProps(defaultDisklessProps)
    val existingCopyDisabledTiered = util.Map.of(
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG, "true"
    )
    assertValid(existingCopyDisabledTiered, topicProps(
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true",
      TopicConfig.RETENTION_MS_CONFIG -> "86400000"),
      defaultDisklessKafkaConfig, remoteStorageConsolidationEnabled = true)
    // The validator does not apply log.diskless.enable. ReplicationControlManager.createTopic
    // rejects this create after it stamps diskless.enable and remote.storage.enable.
    assertValid(noExisting, topicProps(
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      defaultDisklessKafkaConfig, remoteStorageConsolidationEnabled = true)

    // Existing consolidated topic changing remote.log.copy.disable to true.
    val existingConsolidating = util.Map.of(
      TopicConfig.DISKLESS_ENABLE_CONFIG, "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"
    )
    assertInvalid(existingConsolidating, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      copyDisabledError, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // A topic that already has the unsupported setting can turn remote copy back on,
    // delete the key, or change an unrelated config. The stored true is not repaired here.
    val existingCopyDisabledConsolidating = util.Map.of(
      TopicConfig.DISKLESS_ENABLE_CONFIG, "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG, "true"
    )
    assertValid(existingCopyDisabledConsolidating, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "false"),
      kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingCopyDisabledConsolidating, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingCopyDisabledConsolidating, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true",
      TopicConfig.RETENTION_MS_CONFIG -> "86400000"),
      kafkaConfig, remoteStorageConsolidationEnabled = true)

    // Enabling consolidation and disabling remote copy in the same update.
    val existingPureDiskless = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    assertInvalid(existingPureDiskless, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      copyDisabledError, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // A copy-disabled tiered topic cannot switch to diskless while the merged config still
    // stores remote.log.copy.disable=true. Deleting that key in the same change is allowed.
    assertInvalid(existingCopyDisabledTiered, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      copyDisabledError, kafkaConfig,
      disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingCopyDisabledTiered, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)

    // Classic tiered topics and pure diskless topics do not use the consolidation pruning path.
    assertValid(noExisting, topicProps(
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingPureDiskless, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      kafkaConfig, remoteStorageConsolidationEnabled = true)

    // Without consolidation, switched diskless topics still use WAL retention.
    assertValid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_COPY_DISABLE_CONFIG -> "true"),
      kafkaConfig, disklessAllowFromClassic = true)
  }

  @Test
  def testRemoteStorageConsolidationAtCreation(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val noExisting: util.Map[String, String] = util.Map.of()
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."
    val requiresRemoteStorageError = "Diskless topics must have remote storage enabled. Cannot set remote.storage.enable=false when diskless is enabled."

    // Allowed: diskless.enable=true without explicit remote.storage.enable — controller will auto-enable
    assertValid(noExisting, topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true"), kafkaConfig,
      remoteStorageConsolidationEnabled = true)

    // Allowed to set remote.storage.enable=true at creation
    assertValid(noExisting, topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"), kafkaConfig,
      remoteStorageConsolidationEnabled = true)

    // NOT allowed to set diskless.enable=false and remote.log.storage.enable=false explicitly at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"),
      mutualExclusionError,
      kafkaConfig,
      remoteStorageConsolidationEnabled = true)

    // NOT allowed to set diskless.enable=false and remote.storage.enable=true at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      mutualExclusionError,
      kafkaConfig,
      remoteStorageConsolidationEnabled = true)

    // NOT allowed to set diskless.enable=true and remote.storage.enable=false at creation
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"),
      requiresRemoteStorageError,
      kafkaConfig,
      remoteStorageConsolidationEnabled = true)

    // Allowed to set diskless.enable=true and remote.storage.enable=true at creation
    assertValid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      kafkaConfig,
      remoteStorageConsolidationEnabled = true)
  }

  @Test
  def testAllowFromClassicAllowsDisklessAndRemoteStorageAtCreation(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val noExisting: util.Map[String, String] = util.Map.of()
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."

    // Allowed: diskless.enable=true and remote.storage.enable=true at creation with only allowFromClassic (no consolidation)
    assertValid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      kafkaConfig,
      disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = false)

    // NOT allowed when both diskless=true and remote.storage=false (not a valid consolidation mode)
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"),
      mutualExclusionError,
      kafkaConfig,
      disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = false)

    // NOT allowed when diskless=false and remote.storage=true
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      mutualExclusionError,
      kafkaConfig,
      disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = false)

    // NOT allowed when both flags are off
    assertInvalid(noExisting, topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"),
      mutualExclusionError,
      kafkaConfig,
      disklessAllowFromClassic = false, remoteStorageConsolidationEnabled = false)
  }

  @Test
  def testRemoteStorageConsolidationAtUpdate(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."
    val requiresRemoteStorageError = "Diskless topics must have remote storage enabled. Cannot set remote.storage.enable=false when diskless is enabled."

    val existingWithoutDisklessOrRemote = util.Map.of(TopicConfig.RETENTION_MS_CONFIG, "1000")
    val existingWithDisklessFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "false")
    val existingWithDisklessTrue = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    val existingWithRemoteFalse = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    val existingWithRemoteTrue = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")

    val existingWithDisklessTrueRemoteTrue = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true", TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")
    val existingWithDisklessFalseRemoteFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "false", TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    val existingWithDisklessTrueRemoteFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true", TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")

    // Case 1: set diskless.enable=true
    val setDisklessTrue = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true")

    assertInvalid(existingWithoutDisklessOrRemote, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessFalse, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrue, setDisklessTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteFalse, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteTrue, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig, remoteStorageConsolidationEnabled = true)

    // Case 2: set diskless.enable=false
    val setDisklessFalse = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setDisklessFalse, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessFalse, setDisklessFalse, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteFalse, setDisklessFalse, mutualExclusionError, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessTrue, setDisklessFalse,
      "It is invalid to disable diskless.", kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteTrue, setDisklessFalse, mutualExclusionError, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // Case 3: set remote.storage.enable=true
    val setRemoteStorageTrue = topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true")

    assertValid(existingWithoutDisklessOrRemote, setRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessFalse, setRemoteStorageTrue, mutualExclusionError, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrue, setRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithRemoteFalse, setRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithRemoteTrue, setRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)

    // Case 4: set remote.storage.enable=false
    val setRemoteStorageFalse = topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setRemoteStorageFalse, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessFalse, setRemoteStorageFalse, mutualExclusionError, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessTrue, setRemoteStorageFalse, requiresRemoteStorageError, kafkaConfig, remoteStorageConsolidationEnabled = true)
    // With consolidation off the specific invariant does not run. Mutual exclusion must
    // still reject a newly added remote.storage.enable=false on a diskless topic.
    assertInvalid(existingWithDisklessTrue, setRemoteStorageFalse, mutualExclusionError, kafkaConfig)
    assertValid(existingWithRemoteFalse, setRemoteStorageFalse, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteTrue, setRemoteStorageFalse,
      "It is invalid to disable remote storage without deleting remote data. If you want to keep the remote data and turn to read only, please set `remote.storage.enable=true,remote.log.copy.disable=true`. If you want to disable remote storage and delete all remote data, please set `remote.storage.enable=false,remote.log.delete.on.disable=true`.",
      kafkaConfig, remoteStorageConsolidationEnabled = true)

    val setDisklessTrueRemoteStorageTrue = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true", TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true")

    // Case 5: diskless and remote storage stays enabled
    assertValid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageTrue, kafkaConfig, disklessAllowFromClassic = true)
    // someone disables both the remote log system and diskless
    assertInvalid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageTrue, mutualExclusionError, kafkaConfig)

    // Case 6: diskless and remote storage stays disabled
    val setDisklessFalseRemoteStorageFalse = topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false", TopicConfig.DISKLESS_ENABLE_CONFIG -> "false")
    assertValid(existingWithDisklessFalseRemoteFalse, setDisklessFalseRemoteStorageFalse, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessFalseRemoteFalse, setDisklessFalseRemoteStorageFalse, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessFalseRemoteFalse, setDisklessFalseRemoteStorageFalse, kafkaConfig, disklessAllowFromClassic = true)
    assertValid(existingWithDisklessFalseRemoteFalse, setDisklessFalseRemoteStorageFalse, kafkaConfig)

    // Case 7: diskless is enabled and remote storage becomes enabled
    assertValid(existingWithDisklessTrueRemoteFalse, setDisklessTrueRemoteStorageTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrueRemoteFalse, setDisklessTrueRemoteStorageTrue, kafkaConfig, remoteStorageConsolidationEnabled = true)
    // Enabling remote storage on an existing diskless topic is valid on the switch flag alone (no
    // consolidation required): the target state diskless+remote is coherent, matching the switch invariant.
    assertValid(existingWithDisklessTrueRemoteFalse, setDisklessTrueRemoteStorageTrue, kafkaConfig, disklessAllowFromClassic = true)
    assertInvalid(existingWithDisklessTrueRemoteFalse, setDisklessTrueRemoteStorageTrue, mutualExclusionError, kafkaConfig)

    // Case 8: an unrelated config change on a diskless topic that already carries
    // remote.storage.enable=false is not a remote-storage transition, so it stays valid.
    // The controller passes the merged config map, so both overrides show up in the request.
    // This is flag-independent: the same grandfathered shape must stay alterable when
    // consolidation is off.
    val setUnrelatedConfigWithDisklessTrueRemoteFalse = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false",
      TopicConfig.LOCAL_LOG_RETENTION_MS_CONFIG -> "300000")
    assertValid(existingWithDisklessTrueRemoteFalse, setUnrelatedConfigWithDisklessTrueRemoteFalse, kafkaConfig,
      disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrueRemoteFalse, setUnrelatedConfigWithDisklessTrueRemoteFalse, kafkaConfig,
      remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessTrueRemoteFalse, setUnrelatedConfigWithDisklessTrueRemoteFalse, kafkaConfig)
    // Enabling diskless onto an existing remote.storage.enable=false override is not
    // a routine alter of a topic that already has both.
    assertInvalid(existingWithRemoteFalse, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig)
    // Newly adding remote.storage.enable=false on a diskless-only topic is not stay-disabled.
    assertInvalid(existingWithDisklessTrue, setRemoteStorageFalse, mutualExclusionError, kafkaConfig)

    // Case 9: if diskless and remote is enabled, can't disable remote storage.
    // With consolidation the specific invariant fires; without it, mutual exclusion does.
    val setDisklessTrueRemoteStorageFalse = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true", TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false")
    assertInvalid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageFalse, requiresRemoteStorageError, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageFalse, requiresRemoteStorageError, kafkaConfig, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageFalse, mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)
    assertInvalid(existingWithDisklessTrueRemoteTrue, setDisklessTrueRemoteStorageFalse, mutualExclusionError, kafkaConfig)
  }

  @Test
  def testDisklessAllowFromClassicAndRemoteStorageConsolidationAtUpdate(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."
    val requiresRemoteStorageError = "Diskless topics must have remote storage enabled. Cannot set remote.storage.enable=false when diskless is enabled."
    val existingWithoutDisklessOrRemote = util.Map.of(TopicConfig.RETENTION_MS_CONFIG, "1000")
    val existingWithDisklessFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "false")
    val existingWithDisklessTrue = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    val existingWithRemoteFalse = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    val existingWithRemoteTrue = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")

    // Case 1: set diskless.enable=true with allowFromClassic=true
    val setDisklessTrue = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true")

    // With consolidation, enabling diskless without explicit remote.storage.enable is allowed (controller will auto-enable)
    assertValid(existingWithoutDisklessOrRemote, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessFalse, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    // Already diskless — no-op, not rejected (legacy state allowed for existing topics)
    assertValid(existingWithDisklessTrue, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    // Enabling diskless while remote.storage.enable=false is already set is rejected
    assertInvalid(existingWithRemoteFalse, setDisklessTrue, requiresRemoteStorageError, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteFalse, setDisklessTrue, mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)
    // Classic-to-diskless switch: setting diskless.enable=true on a topic with remote.storage.enable=true is valid.
    // In the real controller flow (ConfigurationControlManager.validateAlterConfig), props contains the merged
    // state of existing overrides + requested changes, so remote.storage.enable=true is included in props.
    val setDisklessTrueWithExistingRemoteTrue = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"
    )
    assertValid(existingWithRemoteTrue, setDisklessTrueWithExistingRemoteTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    // CLASSIC→DISKLESS direct switch: both diskless.enable=true and remote.storage.enable=true on a topic with neither config
    assertValid(existingWithoutDisklessOrRemote, setDisklessTrueWithExistingRemoteTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    // Same switch is valid on the switch flag alone (consolidation not required): the switch auto-enables
    // remote storage, so diskless.enable implies remote.storage.enable independent of consolidation.
    assertValid(existingWithoutDisklessOrRemote, setDisklessTrueWithExistingRemoteTrue, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = false)

    // Case 2: set diskless.enable=false with allowFromClassic=true - disabling diskless is still forbidden
    val setDisklessFalse = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setDisklessFalse, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertValid(existingWithDisklessFalse, setDisklessFalse, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithDisklessTrue, setDisklessFalse,
      "It is invalid to disable diskless.", kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteFalse, setDisklessFalse,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
    assertInvalid(existingWithRemoteTrue, setDisklessFalse,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true, remoteStorageConsolidationEnabled = true)
  }

  @Test
  def testCompactedTopicRejectedWhenSwitchingToDiskless(): Unit = {
    // The classic-to-diskless switch is rejected up front (fail-fast) when the topic is compacted.
    // The controller injects remote.storage.enable=true into the switch request, so validation runs
    // on the full config: a diskless topic requires remote storage, which requires cleanup.policy=delete,
    // so the remote-storage delete-policy guard rejects the switch rather than leaving it half-applied.
    // ConfigException, not InvalidConfigurationException, is what that guard throws.
    val kafkaProps = TestUtils.createDummyBrokerConfig()
    kafkaProps.put(RemoteLogManagerConfig.REMOTE_LOG_STORAGE_SYSTEM_ENABLE_PROP, "true")
    val kafkaConfig = KafkaConfig.fromProps(kafkaProps)

    // The controller validates the merged config: ConfigurationControlManager.validateAlterConfig
    // builds allConfigs = existing + altered and passes it as the props to LogConfig.validate.
    // So the compacted topic's cleanup.policy is part of the props the validator sees,
    // alongside the injected diskless.enable=true and remote.storage.enable=true.
    val existingCompactedClassic = util.Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
    val switchToDisklessCompacted = topicProps(
      TopicConfig.CLEANUP_POLICY_CONFIG -> TopicConfig.CLEANUP_POLICY_COMPACT,
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"
    )
    val ex = assertThrows(classOf[ConfigException],
      () => LogConfig.validate(existingCompactedClassic, switchToDisklessCompacted, kafkaConfig.extractLogConfigMap,
        true, true, true, true))
    assertTrue(ex.getMessage.contains("cleanup.policy=delete"),
      s"Expected delete-policy rejection, got: ${ex.getMessage}")

    // Sanity: the same switch on a delete-policy topic is accepted.
    val existingDeleteClassic = util.Map.of(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
    val switchToDisklessDelete = topicProps(
      TopicConfig.CLEANUP_POLICY_CONFIG -> TopicConfig.CLEANUP_POLICY_DELETE,
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"
    )
    LogConfig.validate(existingDeleteClassic, switchToDisklessDelete, kafkaConfig.extractLogConfigMap,
      true, true, true, true)
  }

  @Test
  def testDisklessAndRemoteStorageAtUpdate(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."
    val existingWithoutDisklessOrRemote = util.Map.of(TopicConfig.RETENTION_MS_CONFIG, "1000")
    val existingWithDisklessFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "false")
    val existingWithDisklessTrue = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    val existingWithRemoteFalse = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    val existingWithRemoteTrue = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")

    // Case 1: set diskless.enable=true
    val setDisklessTrue = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true")

    assertInvalid(existingWithoutDisklessOrRemote, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig)
    assertInvalid(existingWithDisklessFalse, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig)
    assertValid(existingWithDisklessTrue, setDisklessTrue, kafkaConfig)
    assertInvalid(existingWithRemoteFalse, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig)
    assertInvalid(existingWithRemoteTrue, setDisklessTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig)

    // Case 2: set diskless.enable=false
    val setDisklessFalse = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setDisklessFalse, kafkaConfig)
    assertValid(existingWithDisklessFalse, setDisklessFalse, kafkaConfig)
    assertInvalid(existingWithDisklessTrue, setDisklessFalse,
      "It is invalid to disable diskless.", kafkaConfig)
    assertInvalid(existingWithRemoteFalse, setDisklessFalse,
      mutualExclusionError, kafkaConfig)
    assertInvalid(existingWithRemoteTrue, setDisklessFalse,
      mutualExclusionError,
      kafkaConfig)

    // Case 3: set remote.storage.enable=true
    val setRemoteStorageTrue = topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true")

    assertValid(existingWithoutDisklessOrRemote, setRemoteStorageTrue, kafkaConfig)
    assertInvalid(existingWithDisklessFalse, setRemoteStorageTrue,
      mutualExclusionError, kafkaConfig)
    assertInvalid(existingWithDisklessTrue, setRemoteStorageTrue,
      mutualExclusionError, kafkaConfig)
    assertValid(existingWithRemoteFalse, setRemoteStorageTrue, kafkaConfig)
    assertValid(existingWithRemoteTrue, setRemoteStorageTrue, kafkaConfig)

    // Case 4: set remote.storage.enable=false
    val setRemoteStorageFalse = topicProps(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setRemoteStorageFalse, kafkaConfig)
    assertInvalid(existingWithDisklessFalse, setRemoteStorageFalse,
      mutualExclusionError, kafkaConfig)
    assertInvalid(existingWithDisklessTrue, setRemoteStorageFalse,
      mutualExclusionError, kafkaConfig)
    assertValid(existingWithRemoteFalse, setRemoteStorageFalse, kafkaConfig)
    assertInvalid(existingWithRemoteTrue, setRemoteStorageFalse,
      "It is invalid to disable remote storage without deleting remote data. If you want to keep the remote data and turn to read only, please set `remote.storage.enable=true,remote.log.copy.disable=true`. If you want to disable remote storage and delete all remote data, please set `remote.storage.enable=false,remote.log.delete.on.disable=true`.",
      kafkaConfig)
  }

  @Test
  def testDisklessAllowFromClassicAtUpdate(): Unit = {
    val kafkaConfig = KafkaConfig.fromProps(TestUtils.createDummyBrokerConfig())
    val mutualExclusionError = "It is not valid to set a value for both diskless.enable and remote.storage.enable unless it's for diskless switch or consolidation."
    val existingWithoutDisklessOrRemote = util.Map.of(TopicConfig.RETENTION_MS_CONFIG, "1000")
    val existingWithDisklessFalse = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "false")
    val existingWithDisklessTrue = util.Map.of(TopicConfig.DISKLESS_ENABLE_CONFIG, "true")
    val existingWithRemoteFalse = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "false")
    val existingWithRemoteTrue = util.Map.of(TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true")

    // Case 1: set diskless.enable=true with allowFromClassic=true
    val setDisklessTrue = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "true")

    assertValid(existingWithoutDisklessOrRemote, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true)
    assertValid(existingWithDisklessFalse, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true)
    assertValid(existingWithDisklessTrue, setDisklessTrue, kafkaConfig, disklessAllowFromClassic = true)
    // Mutual exclusion still applies when existing remote.storage.enable=false
    assertInvalid(existingWithRemoteFalse, setDisklessTrue, mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)
    // Classic-to-diskless switch: setting diskless.enable=true on a topic with remote.storage.enable=true is valid.
    // In the real controller flow (ConfigurationControlManager.validateAlterConfig), props contains the merged
    // state of existing overrides + requested changes, so remote.storage.enable=true is included in props.
    val setDisklessTrueWithExistingRemoteTrue = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true"
    )
    assertValid(existingWithRemoteTrue, setDisklessTrueWithExistingRemoteTrue, kafkaConfig, disklessAllowFromClassic = true)
    // Switch not allowed without allowFromClassic even with merged props
    assertInvalid(existingWithRemoteTrue, setDisklessTrueWithExistingRemoteTrue,
      "It is invalid to enable diskless on an already existing topic.", kafkaConfig, disklessAllowFromClassic = false)

    // Updating both diskless.enable=true and remote.storage.enable=false in the same request must be rejected
    // by mutual exclusion, even when allowFromClassic=true.
    val setDisklessTrueAndRemoteFalse = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false"
    )
    assertInvalid(existingWithRemoteTrue, setDisklessTrueAndRemoteFalse,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)

    // Case 1c: Steady state after switch — a switched topic has both diskless.enable=true and
    // remote.storage.enable=true in existing configs. Updating an unrelated config (e.g. retention.ms)
    // must not be blocked by mutual exclusion. In the controller path, props is the merged state,
    // so both configs appear in requestedConfigs.
    val existingSwitched = util.Map.of(
      TopicConfig.DISKLESS_ENABLE_CONFIG, "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG, "true"
    )
    val setRetentionOnSwitched = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "true",
      TopicConfig.RETENTION_MS_CONFIG -> "86400000"
    )
    assertValid(existingSwitched, setRetentionOnSwitched, kafkaConfig, disklessAllowFromClassic = true)

    // Case 1d: Enabling diskless while simultaneously disabling remote storage (with delete) must still
    // be rejected. The switch bypass only applies when remote storage remains enabled.
    val setDisklessTrueAndRemoteFalseWithDelete = topicProps(
      TopicConfig.DISKLESS_ENABLE_CONFIG -> "true",
      TopicConfig.REMOTE_LOG_STORAGE_ENABLE_CONFIG -> "false",
      TopicConfig.REMOTE_LOG_DELETE_ON_DISABLE_CONFIG -> "true"
    )
    assertInvalid(existingWithRemoteTrue, setDisklessTrueAndRemoteFalseWithDelete,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)

    // Case 2: set diskless.enable=false with allowFromClassic=true - disabling diskless is still forbidden
    val setDisklessFalse = topicProps(TopicConfig.DISKLESS_ENABLE_CONFIG -> "false")

    assertValid(existingWithoutDisklessOrRemote, setDisklessFalse, kafkaConfig, disklessAllowFromClassic = true)
    assertValid(existingWithDisklessFalse, setDisklessFalse, kafkaConfig, disklessAllowFromClassic = true)
    assertInvalid(existingWithDisklessTrue, setDisklessFalse,
      "It is invalid to disable diskless.", kafkaConfig, disklessAllowFromClassic = true)
    assertInvalid(existingWithRemoteFalse, setDisklessFalse,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)
    assertInvalid(existingWithRemoteTrue, setDisklessFalse,
      mutualExclusionError, kafkaConfig, disklessAllowFromClassic = true)
  }

  private def topicProps(entries: (String, String)*): util.Map[String, String] = {
    val props = new util.HashMap[String, String]()
    entries.foreach { case (k, v) => props.put(k, v) }
    props
  }

  private def assertValid(existingConfigs: util.Map[String, String], props: util.Map[String, String], kafkaConfig: KafkaConfig,
                          disklessAllowFromClassic: Boolean = false, remoteStorageConsolidationEnabled: Boolean = false): Unit = {
    LogConfig.validate(existingConfigs, props, kafkaConfig.extractLogConfigMap, true, disklessAllowFromClassic, true, remoteStorageConsolidationEnabled)
  }

  private def assertInvalid(existingConfigs: util.Map[String, String], props: util.Map[String, String], expectedMessage: String,
                            kafkaConfig: KafkaConfig, disklessAllowFromClassic: Boolean = false, remoteStorageConsolidationEnabled: Boolean = false): Unit = {
    val ex = assertThrows(classOf[InvalidConfigurationException],
      () => LogConfig.validate(existingConfigs, props, kafkaConfig.extractLogConfigMap, true, disklessAllowFromClassic, true, remoteStorageConsolidationEnabled))
    assertEquals(expectedMessage, ex.getMessage)
  }

}
