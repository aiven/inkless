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
package org.apache.kafka.server.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.common.record.CompressionType;
import org.apache.kafka.common.record.Records;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.record.BrokerCompressionType;

import java.util.HashSet;
import java.util.List;

import static org.apache.kafka.common.config.ConfigDef.Importance.HIGH;
import static org.apache.kafka.common.config.ConfigDef.Importance.LOW;
import static org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM;
import static org.apache.kafka.common.config.ConfigDef.Range.atLeast;
import static org.apache.kafka.common.config.ConfigDef.Range.between;
import static org.apache.kafka.common.config.ConfigDef.Type.BOOLEAN;
import static org.apache.kafka.common.config.ConfigDef.Type.INT;
import static org.apache.kafka.common.config.ConfigDef.Type.LIST;
import static org.apache.kafka.common.config.ConfigDef.Type.LONG;
import static org.apache.kafka.common.config.ConfigDef.Type.STRING;

public class ServerConfigs {
    /** ********* General Configuration ***********/
    public static final String BROKER_ID_CONFIG = "broker.id";
    public static final int BROKER_ID_DEFAULT = -1;
    public static final String BROKER_ID_DOC = "The broker id for this server.";

    public static final String MESSAGE_MAX_BYTES_CONFIG = "message.max.bytes";
    public static final String MESSAGE_MAX_BYTES_DOC = TopicConfig.MAX_MESSAGE_BYTES_DOC +
            "This can be set per topic with the topic level <code>" + TopicConfig.MAX_MESSAGE_BYTES_CONFIG + "</code> config.";
    public static final String MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG = ServerTopicConfigSynonyms.serverSynonym(TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG);
    public static final String MAX_DECOMPRESSED_MESSAGE_BYTES_DOC = TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_DOC +
            " This can be set per topic with the topic level <code>" + TopicConfig.MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG + "</code> config.";

    public static final String NUM_IO_THREADS_CONFIG = "num.io.threads";
    public static final int NUM_IO_THREADS_DEFAULT = 8;
    public static final String NUM_IO_THREADS_DOC = "The number of threads that the server uses for processing requests, which may include disk I/O";

    public static final String BACKGROUND_THREADS_CONFIG = "background.threads";
    public static final int BACKGROUND_THREADS_DEFAULT = 10;
    public static final String BACKGROUND_THREADS_DOC = "The number of threads to use for various background processing tasks";

    public static final String NUM_REPLICA_ALTER_LOG_DIRS_THREADS_CONFIG = "num.replica.alter.log.dirs.threads";
    public static final String NUM_REPLICA_ALTER_LOG_DIRS_THREADS_DOC = "The number of threads that can move replicas between log directories, which may include disk I/O. " +
            "The default value is equal to the number of directories specified in the <code>" + ServerLogConfigs.LOG_DIR_CONFIG + "</code> or <code>" + ServerLogConfigs.LOG_DIRS_CONFIG + "</code> configuration property.";

    public static final String REQUEST_TIMEOUT_MS_CONFIG = CommonClientConfigs.REQUEST_TIMEOUT_MS_CONFIG;
    public static final int REQUEST_TIMEOUT_MS_DEFAULT = 30000;
    public static final String REQUEST_TIMEOUT_MS_DOC = CommonClientConfigs.REQUEST_TIMEOUT_MS_DOC;

    public static final String SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG = CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG;
    public static final long DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MS = CommonClientConfigs.DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MS;
    public static final String SOCKET_CONNECTION_SETUP_TIMEOUT_MS_DOC = CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MS_DOC;

    public static final String SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG = CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG;
    public static final long SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS = CommonClientConfigs.DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS;
    public static final String SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_DOC = CommonClientConfigs.SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_DOC;

    public static final String DELETE_TOPIC_ENABLE_CONFIG = "delete.topic.enable";
    public static final boolean DELETE_TOPIC_ENABLE_DEFAULT = true;
    public static final String DELETE_TOPIC_ENABLE_DOC = "When set to true, topics can be deleted by the admin client. " +
            "When set to false, deletion requests will be explicitly rejected by the broker.";

    public static final String COMPRESSION_TYPE_CONFIG = ServerTopicConfigSynonyms.serverSynonym(TopicConfig.COMPRESSION_TYPE_CONFIG);
    public static final String COMPRESSION_TYPE_DOC = "Specify the final compression type for a given topic. This configuration accepts the standard compression codecs " +
            "('gzip', 'snappy', 'lz4', 'zstd'). It additionally accepts 'uncompressed' which is equivalent to no compression; and " +
            "'producer' which means retain the original compression codec set by the producer.";

    public static final String COMPRESSION_GZIP_LEVEL_CONFIG = ServerTopicConfigSynonyms.serverSynonym(TopicConfig.COMPRESSION_GZIP_LEVEL_CONFIG);
    public static final String COMPRESSION_GZIP_LEVEL_DOC = "The compression level to use if " + COMPRESSION_TYPE_CONFIG + " is set to 'gzip'.";
    public static final String COMPRESSION_LZ4_LEVEL_CONFIG = ServerTopicConfigSynonyms.serverSynonym(TopicConfig.COMPRESSION_LZ4_LEVEL_CONFIG);
    public static final String COMPRESSION_LZ4_LEVEL_DOC = "The compression level to use if " + COMPRESSION_TYPE_CONFIG + " is set to 'lz4'.";
    public static final String COMPRESSION_ZSTD_LEVEL_CONFIG = ServerTopicConfigSynonyms.serverSynonym(TopicConfig.COMPRESSION_ZSTD_LEVEL_CONFIG);
    public static final String COMPRESSION_ZSTD_LEVEL_DOC = "The compression level to use if " + COMPRESSION_TYPE_CONFIG + " is set to 'zstd'.";

    /***************** rack configuration *************/
    public static final String BROKER_RACK_CONFIG = "broker.rack";
    public static final String BROKER_RACK_DOC = "Rack of the broker. This will be used in rack aware replication assignment for fault tolerance. Examples: <code>RACK1</code>, <code>us-east-1d</code>";

    /** ********* Controlled shutdown configuration ***********/
    public static final String CONTROLLED_SHUTDOWN_ENABLE_CONFIG = "controlled.shutdown.enable";
    public static final boolean CONTROLLED_SHUTDOWN_ENABLE_DEFAULT = true;
    public static final String CONTROLLED_SHUTDOWN_ENABLE_DOC = "Enable controlled shutdown of the server.";

    /** ********* Fetch Configuration **************/
    public static final String MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_CONFIG = "max.incremental.fetch.session.cache.slots";
    public static final int MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_DEFAULT = 1000;
    public static final String MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_DOC = "The maximum number of total incremental fetch sessions that we will maintain. FetchSessionCache is sharded into 8 shards and the limit is equally divided among all shards. Sessions are allocated to each shard in round-robin. Only entries within a shard are considered eligible for eviction.";

    public static final String FETCH_MAX_BYTES_CONFIG = "fetch.max.bytes";
    public static final int FETCH_MAX_BYTES_DEFAULT = 55 * 1024 * 1024;
    public static final String FETCH_MAX_BYTES_DOC = "The maximum number of bytes we will return for a fetch request. Must be at least 1024.";

    /** ********* Diskless Fetch Batch Configuration ***********/
    public static final String DISKLESS_FETCH_MIN_BYTES_CONFIG = "diskless.fetch.min.bytes";
    public static final int DISKLESS_FETCH_MIN_BYTES_DEFAULT = 1;
    public static final String DISKLESS_FETCH_MIN_BYTES_DOC = "The minimum number of bytes to return for a fetch request. " +
            "If the number of bytes available is less than this value, the request will wait until more data is available or the maximum wait time is reached. " +
            "This configuration will override the consumer's <code>fetch.min.bytes</code> setting for diskless fetch requests if the consumer config value is lower than the broker's setting. " +
            "This is a protective configuration to ensure the operator can control how often to return fetch responses";

    public static final String DISKLESS_FETCH_MAX_WAIT_MS_CONFIG = "diskless.fetch.max.wait.ms";
    public static final int DISKLESS_FETCH_MAX_WAIT_MS_DEFAULT = 100;  // Half of the default fetch.max.wait.ms
    public static final String DISKLESS_FETCH_MAX_WAIT_MS_DOC = "The maximum time to wait for a fetch request to be fulfilled. " +
            "If the request is not fulfilled within this time, it will return an empty response. This is useful for reducing latency in high-throughput scenarios. " +
            "This configuration will override the consumer's <code>fetch.max.wait.ms</code> setting for diskless fetch requests if the consumer config value is lower than the broker's setting. " +
            "This is a protective configuration to ensure the operator can control how often to return fetch responses";

    public static final String MESSAGE_MAX_ARRAY_LENGTH_CONFIG = "message.max.array.length";
    public static final int MESSAGE_MAX_ARRAY_LENGTH_DEFAULT = MessageUtil.MAX_ARRAY_LENGTH;
    public static final String MESSAGE_MAX_ARRAY_LENGTH_DOC = "The maximum number of elements the protocol message readers accept for any single array, rejecting " +
        "larger declarations before reading them. Applies to every message this process parses, including " +
        "requests, responses and on-disk state such as producer snapshots. Raise it if a legitimate message " +
        "(for example a producer snapshot with more producer IDs) exceeds the limit.";

    /** ********* Request Limit Configuration **************/
    public static final String MAX_REQUEST_PARTITION_SIZE_LIMIT_CONFIG = "max.request.partition.size.limit";
    public static final int MAX_REQUEST_PARTITION_SIZE_LIMIT_DEFAULT = 2000;
    public static final String MAX_REQUEST_PARTITION_SIZE_LIMIT_DOC = "The maximum number of partitions can be served in one request.";

    /** Internal Configurations **/
    public static final String UNSTABLE_API_VERSIONS_ENABLE_CONFIG = "unstable.api.versions.enable";
    public static final String UNSTABLE_FEATURE_VERSIONS_ENABLE_CONFIG = "unstable.feature.versions.enable";

    /** Diskless Configurations **/
    public static final String DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG = "diskless.storage.system.enable";
    public static final boolean DISKLESS_STORAGE_SYSTEM_ENABLE_DEFAULT = false;
    public static final String DISKLESS_STORAGE_SYSTEM_ENABLE_DOC = "Enable the diskless storage system. " +
        "This enables diskless topics alongside classic topics.";

    public static final String DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG = "diskless.allow.from.classic.enable";
    public static final boolean DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_DEFAULT = false;
    public static final String DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_DOC = "Allow switching existing topics from classic (diskless.enable=false) to diskless (diskless.enable=true). " +
        "This should only be enabled in non-production environments for testing or switching purposes. " +
        "When enabled, topics can have their diskless.enable config changed from false to true. " +
        "Requires diskless.remote.storage.consolidation.enable=true at the broker level, " +
        "which in turn requires diskless.managed.rf.enable=true and remote.log.storage.system.enable=true.";

    // When enabled, diskless topics are created with user-defined replication factor.
    // RF=-1 resolves to default.replication.factor. Explicit RF values (1, 2, 3, ...) are accepted.
    // Placement uses standard rack-aware assignment.
    // When disabled (default), diskless topics use legacy RF=1 behavior (RF=-1 resolves to 1, RF > 1 rejected).
    // This config affects topic creation, add-partitions (manual assignments allowed when enabled), and
    // partition reassignments (replication-factor changes on existing diskless topics are allowed when enabled).
    public static final String DISKLESS_MANAGED_REPLICAS_ENABLE_CONFIG = "diskless.managed.rf.enable";
    public static final boolean DISKLESS_MANAGED_REPLICAS_ENABLE_DEFAULT = false;
    public static final String DISKLESS_MANAGED_REPLICAS_ENABLE_DOC = "When enabled, new diskless topics are created " +
        "with user-defined replication factor. RF=-1 resolves to default.replication.factor. " +
        "Explicit RF values are accepted. Placement uses standard rack-aware assignment. " +
        "When disabled, diskless topics use legacy RF=1 behavior.";

    public static final String DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_CONFIG = "diskless.remote.storage.consolidation.enable";
    public static final boolean DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_DEFAULT = false;
    public static final String DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_DOC = "When enabled, it allows topics to set both " +
        "diskless.enable=true and remote.storage.enable=true. Setting both, including enabling remote.storage.enable later " +
        "on an already-diskless topic, starts consolidating Diskless WAL segments into Kafka tiered log storage on the configured topic. " +
        "Requires diskless.managed.rf.enable=true and remote.log.storage.system.enable=true at the broker level.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_CONFIG = "diskless.consolidation.fetch.max.bytes";
    public static final int DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_DEFAULT = 10 * 1024 * 1024; // 10MB
    public static final String DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_DOC = "The maximum number of bytes per partition the consolidation " +
        "fetcher will request per iteration. Larger values fetch more batches per iteration, reducing control-plane query frequency. " +
        "For consolidated topics, keep topic-level segment.bytes greater than max.message.bytes; otherwise the fetcher must clamp " +
        "the per-partition request size to leave headroom for a whole-batch control-plane overshoot.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_CONFIG = "diskless.consolidation.fetch.response.max.bytes";
    public static final int DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_DEFAULT = 64 * 1024 * 1024; // 64MB
    public static final String DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_DOC = "The maximum total bytes the consolidation fetcher " +
        "will accept across all partitions in a single fetch response. Caps aggregate network I/O per request when multiple " +
        "partitions are fetched from the same leader.";

    public static final String DISKLESS_CONSOLIDATION_NUM_FETCHERS_CONFIG = "diskless.consolidation.num.fetchers";
    public static final int DISKLESS_CONSOLIDATION_NUM_FETCHERS_DEFAULT = 1;
    public static final String DISKLESS_CONSOLIDATION_NUM_FETCHERS_DOC = "The number of consolidation fetcher threads. " +
        "Controls parallelism of consolidation independently from inter-broker replication (num.replica.fetchers).";

    public static final String DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_CONFIG = "diskless.consolidation.fetch.find.batches.max.per.partition";
    public static final int DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_DEFAULT = 0;
    public static final String DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_DOC = "The maximum number of batch coordinates " +
        "to return per partition per PG query for the consolidation fetcher. A value of 0 means unlimited (return all available). " +
        "Larger values improve the batch coordinate buffer hit rate since more iterations can be served from memory. " +
        "Overrides the shared fetch.find.batches.max.per.partition for consolidation only.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_CONFIG = "diskless.consolidation.fetch.metadata.thread.pool.size";
    public static final int DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_DEFAULT = 4;
    public static final String DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_DOC = "Thread pool size for the consolidation fetcher " +
        "to concurrently query batch coordinates from the control plane. Lower than the consumer fetch pool since consolidation is background work.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_CONFIG = "diskless.consolidation.fetch.data.thread.pool.size";
    public static final int DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_DEFAULT = 8;
    public static final String DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_DOC = "Thread pool size for the consolidation fetcher " +
        "to concurrently fetch data files from remote storage. Lower than the consumer fetch pool since consolidation is background work.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_CONFIG = "diskless.consolidation.fetch.min.bytes";
    public static final int DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_DEFAULT = 8 * 1024 * 1024; // 8MB
    public static final String DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_DOC = "The minimum number of bytes the consolidation fetcher will wait for " +
        "before returning. Combined with diskless.consolidation.fetch.max.wait.ms, controls how often the fetcher wakes up when there is little new data.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_CONFIG = "diskless.consolidation.fetch.max.wait.ms";
    public static final int DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_DEFAULT = 1000;
    public static final String DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_DOC = "The maximum time the consolidation fetcher will wait " +
        "for minBytes of data before returning. Higher values reduce iteration frequency when there is little new data.";
    public static final String DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_CONFIG = "diskless.consolidation.fetch.rate.limit.bytes.per.second";
    public static final long DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT = Long.MAX_VALUE;
    public static final String DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_DOC = "The maximum rate in bytes per second " +
        "at which consolidation fetches data from object storage. Limits aggregate bandwidth across all consolidation fetcher threads " +
        "on the broker. Set to 0 to pause all consolidation fetches. " +
        "Set to " + Long.MAX_VALUE + " (default) to disable rate limiting. This config can be updated dynamically.";

    public static final String DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_CONFIG = "diskless.consolidation.fetch.lagging.request.rate.limit";
    public static final int DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_DEFAULT = 0;
    public static final String DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_DOC = "Maximum request rate (requests per second) " +
        "for consolidation cold-path fetches. 0 (default) means unlimited -- consolidation is internal background work and does not " +
        "need throttling under normal conditions. Set > 0 as a safety valve to bound object storage request rate from consolidation.";

    public static final String CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_CONFIG = "classic.remote.storage.force.enable";
    public static final boolean CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_DEFAULT = false;
    public static final String CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_DOC = "Force classic topics to be created with remote.storage.enable=true, " +
        "unless excluded by topic-level exceptions such as diskless topics, compacted topics, internal topics, or explicit exclusion regex rules.";

    public static final String CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_CONFIG = "classic.remote.storage.force.exclude.topic.regexes";
    public static final List<String> CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_DEFAULT = List.of();
    public static final String CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_DOC = "A list of topic name regular expressions excluded from " +
        "classic.remote.storage.force.enable.";

    public static final String DISKLESS_FORCE_ENABLE_CONFIG = "diskless.force.enable";
    public static final boolean DISKLESS_FORCE_ENABLE_DEFAULT = false;
    public static final String DISKLESS_FORCE_ENABLE_DOC = "Force topics to be created with diskless.enable=true when their name matches " +
        "at least one regex in diskless.force.include.topic.regexes. Excluded: system topics and compacted topics. " +
        "Can be enabled simultaneously with classic.remote.storage.force.enable; the diskless interceptor takes priority " +
        "for matching topics (first-match-wins).";

    public static final String DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_CONFIG = "diskless.force.include.topic.regexes";
    public static final List<String> DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_DEFAULT = List.of();
    public static final String DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_DOC = "A list of topic name regular expressions that define " +
        "the allow list for diskless.force.enable. Topics matching at least one regex will be forced to diskless.enable=true. " +
        "Topics starting with \"__\" are always excluded regardless of regex matches.";


    /************* Authorizer Configuration ***********/
    public static final String AUTHORIZER_CLASS_NAME_CONFIG = "authorizer.class.name";
    public static final String AUTHORIZER_CLASS_NAME_DEFAULT = "";
    public static final String AUTHORIZER_CLASS_NAME_DOC = "The fully qualified name of a class that implements <code>" +
           Authorizer.class.getName() + "</code> interface, which is used by the broker for authorization.";
    public static final String EARLY_START_LISTENERS_CONFIG = "early.start.listeners";
    public static final String EARLY_START_LISTENERS_DOC = "A comma-separated list of listener names which may be started before the authorizer has finished " +
            "initialization. This is useful when the authorizer is dependent on the cluster itself for bootstrapping, as is the case for " +
            "the StandardAuthorizer (which stores ACLs in the metadata log.) By default, all listeners included in controller.listener.names " +
            "will also be early start listeners. A listener should not appear in this list if it accepts external traffic.";
    public static final ConfigDef CONFIG_DEF =  new ConfigDef()
            .define(BROKER_ID_CONFIG, INT, BROKER_ID_DEFAULT, HIGH, BROKER_ID_DOC)
            .define(MESSAGE_MAX_BYTES_CONFIG, INT, ServerLogConfigs.MAX_MESSAGE_BYTES_DEFAULT, atLeast(0), HIGH, MESSAGE_MAX_BYTES_DOC)
            .define(MAX_DECOMPRESSED_MESSAGE_BYTES_CONFIG, INT, ServerLogConfigs.MAX_DECOMPRESSED_MESSAGE_BYTES_DEFAULT, between(1, Records.SOFT_MAX_ARRAY_LENGTH), MEDIUM, MAX_DECOMPRESSED_MESSAGE_BYTES_DOC)
            .define(NUM_IO_THREADS_CONFIG, INT, NUM_IO_THREADS_DEFAULT, atLeast(1), HIGH, NUM_IO_THREADS_DOC)
            .define(NUM_REPLICA_ALTER_LOG_DIRS_THREADS_CONFIG, INT, null, HIGH, NUM_REPLICA_ALTER_LOG_DIRS_THREADS_DOC)
            .define(BACKGROUND_THREADS_CONFIG, INT, BACKGROUND_THREADS_DEFAULT, atLeast(1), HIGH, BACKGROUND_THREADS_DOC)
            .define(REQUEST_TIMEOUT_MS_CONFIG, INT, REQUEST_TIMEOUT_MS_DEFAULT, HIGH, REQUEST_TIMEOUT_MS_DOC)
            .define(SOCKET_CONNECTION_SETUP_TIMEOUT_MS_CONFIG, LONG, DEFAULT_SOCKET_CONNECTION_SETUP_TIMEOUT_MS, MEDIUM, SOCKET_CONNECTION_SETUP_TIMEOUT_MS_DOC)
            .define(SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_CONFIG, LONG, SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS, MEDIUM, SOCKET_CONNECTION_SETUP_TIMEOUT_MAX_MS_DOC)
            /************* Authorizer Configuration ***********/
            .define(AUTHORIZER_CLASS_NAME_CONFIG, STRING, AUTHORIZER_CLASS_NAME_DEFAULT, new ConfigDef.NonNullValidator(), LOW, AUTHORIZER_CLASS_NAME_DOC)
            .define(EARLY_START_LISTENERS_CONFIG, STRING, null,  HIGH, EARLY_START_LISTENERS_DOC)
            /************ Rack Configuration ******************/
            .define(BROKER_RACK_CONFIG, STRING, null, MEDIUM, BROKER_RACK_DOC)
            /** ********* Controlled shutdown configuration ***********/
            .define(CONTROLLED_SHUTDOWN_ENABLE_CONFIG, BOOLEAN, CONTROLLED_SHUTDOWN_ENABLE_DEFAULT, MEDIUM, CONTROLLED_SHUTDOWN_ENABLE_DOC)
            .define(DELETE_TOPIC_ENABLE_CONFIG, BOOLEAN, DELETE_TOPIC_ENABLE_DEFAULT, HIGH, DELETE_TOPIC_ENABLE_DOC)
            .define(COMPRESSION_TYPE_CONFIG, STRING, ServerLogConfigs.COMPRESSION_TYPE_DEFAULT, ConfigDef.ValidString.in(BrokerCompressionType.names().toArray(new String[0])), HIGH, COMPRESSION_TYPE_DOC)
            .define(COMPRESSION_GZIP_LEVEL_CONFIG, INT, CompressionType.GZIP.defaultLevel(), CompressionType.GZIP.levelValidator(), MEDIUM, COMPRESSION_GZIP_LEVEL_DOC)
            .define(COMPRESSION_LZ4_LEVEL_CONFIG, INT, CompressionType.LZ4.defaultLevel(), CompressionType.LZ4.levelValidator(), MEDIUM, COMPRESSION_LZ4_LEVEL_DOC)
            .define(COMPRESSION_ZSTD_LEVEL_CONFIG, INT, CompressionType.ZSTD.defaultLevel(), CompressionType.ZSTD.levelValidator(), MEDIUM, COMPRESSION_ZSTD_LEVEL_DOC)
            /** ********* Fetch Configuration **************/
            .define(MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_CONFIG, INT, MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_DEFAULT, atLeast(0), MEDIUM, MAX_INCREMENTAL_FETCH_SESSION_CACHE_SLOTS_DOC)
            .define(FETCH_MAX_BYTES_CONFIG, INT, FETCH_MAX_BYTES_DEFAULT, atLeast(1024), MEDIUM, FETCH_MAX_BYTES_DOC)

            /** ********* Diskless Fetch Batch Configuration ***********/
            .define(DISKLESS_FETCH_MIN_BYTES_CONFIG, INT, DISKLESS_FETCH_MIN_BYTES_DEFAULT, atLeast(1), MEDIUM,
                DISKLESS_FETCH_MIN_BYTES_DOC)
            .define(DISKLESS_FETCH_MAX_WAIT_MS_CONFIG, INT, DISKLESS_FETCH_MAX_WAIT_MS_DEFAULT, atLeast(0), MEDIUM,
                DISKLESS_FETCH_MAX_WAIT_MS_DOC)

            /** ********* Request Limit Configuration ***********/
            .define(MAX_REQUEST_PARTITION_SIZE_LIMIT_CONFIG, INT, MAX_REQUEST_PARTITION_SIZE_LIMIT_DEFAULT, atLeast(1), MEDIUM, MAX_REQUEST_PARTITION_SIZE_LIMIT_DOC)
            /** Diskless Configurations **/
            .define(DISKLESS_STORAGE_SYSTEM_ENABLE_CONFIG, BOOLEAN, DISKLESS_STORAGE_SYSTEM_ENABLE_DEFAULT, HIGH,
                DISKLESS_STORAGE_SYSTEM_ENABLE_DOC)
            .define(DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_CONFIG, BOOLEAN, DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_DEFAULT, LOW,
                DISKLESS_ALLOW_FROM_CLASSIC_ENABLE_DOC)
            .define(DISKLESS_MANAGED_REPLICAS_ENABLE_CONFIG, BOOLEAN, DISKLESS_MANAGED_REPLICAS_ENABLE_DEFAULT, MEDIUM, DISKLESS_MANAGED_REPLICAS_ENABLE_DOC)
            .define(DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_CONFIG, BOOLEAN, DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_DEFAULT,
                MEDIUM, DISKLESS_REMOTE_STORAGE_CONSOLIDATION_ENABLE_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_FETCH_MAX_BYTES_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_FETCH_RESPONSE_MAX_BYTES_DOC)
            .define(DISKLESS_CONSOLIDATION_NUM_FETCHERS_CONFIG, INT, DISKLESS_CONSOLIDATION_NUM_FETCHERS_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_NUM_FETCHERS_DOC)
            .define(DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_CONFIG, INT, DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_DEFAULT,
                atLeast(0), LOW, DISKLESS_CONSOLIDATION_FIND_BATCHES_MAX_PER_PARTITION_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_FETCH_METADATA_THREAD_POOL_SIZE_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_FETCH_DATA_THREAD_POOL_SIZE_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_DEFAULT,
                atLeast(1), LOW, DISKLESS_CONSOLIDATION_FETCH_MIN_BYTES_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_DEFAULT,
                atLeast(0), LOW, DISKLESS_CONSOLIDATION_FETCH_MAX_WAIT_MS_DOC)
            // atLeast(0): 0 is a valid value (pauses all consolidation fetches), consistent with
            // leader/follower replication throttle semantics (QuotaConfig.brokerQuotaConfigs).
            .define(DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_CONFIG, LONG, DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_DEFAULT,
                atLeast(0), LOW, DISKLESS_CONSOLIDATION_FETCH_RATE_LIMIT_BYTES_PER_SECOND_DOC)
            .define(DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_CONFIG, INT, DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_DEFAULT,
                atLeast(0), LOW, DISKLESS_CONSOLIDATION_FETCH_LAGGING_REQUEST_RATE_LIMIT_DOC)
            .define(CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_CONFIG, BOOLEAN, CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_DEFAULT, LOW,
                CLASSIC_REMOTE_STORAGE_FORCE_ENABLE_DOC)
            .define(CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_CONFIG, LIST, CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_DEFAULT,
                ConfigDef.LambdaValidator.with(
                    (name, value) -> {
                        @SuppressWarnings("unchecked")
                        List<String> values = (List<String>) value;
                        if (values == null) {
                            return;
                        }
                        HashSet<String> uniqueValues = new HashSet<>(values);
                        if (uniqueValues.size() != values.size()) {
                            throw new ConfigException(name, value, "List values must not contain duplicates");
                        }
                    },
                    () -> "non-duplicate list"), LOW, CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_DOC)
            .define(DISKLESS_FORCE_ENABLE_CONFIG, BOOLEAN, DISKLESS_FORCE_ENABLE_DEFAULT, LOW,
                DISKLESS_FORCE_ENABLE_DOC)
            .define(DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_CONFIG, LIST, DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_DEFAULT,
                ConfigDef.LambdaValidator.with(
                    (name, value) -> {
                        @SuppressWarnings("unchecked")
                        List<String> values = (List<String>) value;
                        if (values == null) {
                            return;
                        }
                        HashSet<String> uniqueValues = new HashSet<>(values);
                        if (uniqueValues.size() != values.size()) {
                            throw new ConfigException(name, value, "List values must not contain duplicates");
                        }
                    },
                    () -> "non-duplicate list"), LOW, DISKLESS_FORCE_INCLUDE_TOPIC_REGEXES_DOC)
            /** Internal Configurations **/
            // This indicates whether unreleased APIs should be advertised by this node.
            .defineInternal(UNSTABLE_API_VERSIONS_ENABLE_CONFIG, BOOLEAN, false, HIGH)
            // This indicates whether unreleased MetadataVersions should be enabled on this node.
            .defineInternal(UNSTABLE_FEATURE_VERSIONS_ENABLE_CONFIG, BOOLEAN, false, HIGH)
            .defineInternal(MESSAGE_MAX_ARRAY_LENGTH_CONFIG, INT, MESSAGE_MAX_ARRAY_LENGTH_DEFAULT, atLeast(1), LOW, MESSAGE_MAX_ARRAY_LENGTH_DOC);
}
