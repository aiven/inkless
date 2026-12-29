=================
Diskless Configs
=================
.. Generated from *Config.java classes by io.aiven.inkless.doc.ConfigsDocs

-----------------
InklessConfig
-----------------
Under ``inkless.``

``control.plane.class``
  The control plane implementation class

  * Type: class
  * Default: io.aiven.inkless.control_plane.InMemoryControlPlane
  * Valid Values: Any implementation of io.aiven.inkless.control_plane.ControlPlane
  * Importance: high

``produce.buffer.max.bytes``
  The max size of the buffer to accumulate produce requests. This is a best effort limit that cannot always be strictly enforced.

  * Type: int
  * Default: 8388608 (8 mebibytes)
  * Valid Values: [1,...]
  * Importance: high

``produce.commit.interval.ms``
  The interval with which produced data are committed.

  * Type: int
  * Default: 250
  * Valid Values: [1,...]
  * Importance: high

``storage.backend.class``
  The storage backend implementation class

  * Type: string
  * Default: io.aiven.inkless.storage_backend.in_memory.InMemoryStorage
  * Valid Values: non-empty string
  * Importance: high

``client.az.listener.map``
  Cluster-wide mapping from AZ-specific listener aliases to physical availability zone (rack) IDs, used for listener-based AZ routing of diskless topic metadata. Format is a comma-separated list of LISTENER=az pairs, for example SASL_SSL_US_EAST_1_AZ_1=use1-az1,SASL_SSL_US_EAST_1_AZ_2=use1-az2. Every broker should use the same mapping. Listener names are matched case-insensitively (normalized to upper case). Defaults to empty (feature disabled).

  * Type: list
  * Default: ""
  * Importance: medium

``fetch.lagging.consumer.request.rate.limit``
  Maximum object storage GET requests per second for lagging consumer data fetches. A value of 0 disables the limit; the lagging consumer thread pool (fetch.lagging.consumer.thread.pool.size) then governs the steady-state GET rate at pool size divided by GET latency. Set a positive value to bound the sustained request rate independent of storage latency, for example to cap object storage request cost. The limiter is a token bucket sized to this value, so an idle bucket allows an initial one-second burst up to it before settling to the sustained rate. Note: when a positive limit is set, hedge requests triggered by slow fetches, if enabled, are exempt from it, so the effective GET rate can reach up to 2x the configured value.

  * Type: int
  * Default: 0
  * Valid Values: [0,...,1000000]
  * Importance: medium

``fetch.lagging.consumer.threshold.ms``
  The time threshold in milliseconds to distinguish between recent and lagging consumers. Fetch requests for data strictly older than this threshold (dataAge > threshold, based on batch timestamp) will use the lagging consumer path. Set to -1 to use the default heuristic: the cache expiration lifespan. This provides a grace period ensuring data remains in cache before being considered 'lagging', accounting for cache warm-up and typical consumer lag variations. Must be >= cache expiration lifespan (see consume.cache.expiration.lifespan.sec). This is a startup-only configuration (no dynamic reconfiguration support). Both threshold and cache lifespan must be set together at startup to maintain the constraint.

  * Type: long
  * Default: -1
  * Valid Values: [-1,...]
  * Importance: medium

``object.key.prefix``
  The object storage key prefix. It cannot start of finish with a slash.

  * Type: string
  * Default: ""
  * Valid Values: non-null string
  * Importance: medium

``produce.max.upload.attempts``
  The max number of attempts to upload a file to the object storage.

  * Type: int
  * Default: 3
  * Valid Values: [1,...]
  * Importance: medium

``produce.upload.backoff.ms``
  The number of millisecond to back off for before the next upload attempt.

  * Type: int
  * Default: 10
  * Valid Values: [0,...]
  * Importance: medium

``consolidation.cleanup.interval.ms``
  The interval with which to run consolidated diskless WAL pruning on each broker. The default is 1 minute, which matches retention.enforcement.interval.ms and sustains the default consolidation cleanup rate with a 2000-batch cap.

  * Type: int
  * Default: 60000 (1 minute)
  * Valid Values: [1,...]
  * Importance: low

``consolidation.cleanup.max.batches.per.request``
  The maximum number of batches to delete per partition during one consolidation cleanup request. A value of 0 means no cap and deletes all eligible batches in one request. A positive value bounds the delete to that many batches per pass, so a deep backlog drains over successive cleanup cycles instead of one unbounded request. It should exceed the per-interval batch creation rate: capacity is this value per consolidation.cleanup.interval.ms. With the defaults, this sustains up to 33 batches/s per partition, and a 1,000,000-batch backlog drains in about 8 hours. A higher batch-row rate needs a proportionally higher value here or a shorter consolidation.cleanup.interval.ms.

  * Type: int
  * Default: 2000
  * Valid Values: [0,...]
  * Importance: low

``consume.batch.coordinate.cache.enabled``
  If true, the Batch Coordinate cache is enabled.

  * Type: boolean
  * Default: true
  * Importance: low

``consume.batch.coordinate.cache.ttl.ms``
  Time to live in milliseconds for an entry in the Batch Coordinate cache. The time to live must be <= half of the value of file.cleaner.retention.period.ms.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: low

``consume.cache.block.bytes``
  The number of bytes to fetch as a single block from object storage when serving fetch requests.

  * Type: int
  * Default: 16777216 (16 mebibytes)
  * Importance: low

``consume.cache.expiration.lifespan.sec``
  The lifespan in seconds of a cache entry before it will be removed from all storages.

  * Type: int
  * Default: 60
  * Valid Values: [10,...]
  * Importance: low

``consume.cache.expiration.max.idle.sec``
  The maximum idle time in seconds before a cache entry will be removed from all storages. -1 means disabled, and entries will not be removed based on idle time.

  * Type: int
  * Default: -1
  * Valid Values: [-1,...]
  * Importance: low

``consume.cache.max.bytes``
  Best-effort limit on cached data based on the sum of cached payload byte lengths. When set to a value greater than 0, byte-based eviction is used instead of count-based (consume.cache.max.count). Set to 0 (default) to use count-based eviction.

  * Type: long
  * Default: 0
  * Valid Values: [0,...]
  * Importance: low

``consume.cache.max.count``
  The maximum number of objects to cache in memory.

  * Type: long
  * Default: 1000
  * Valid Values: [1,...]
  * Importance: low

``consume.cross.tier.log.start.cache.enabled``
  If true, the cross-tier log start offset cache is enabled. It caches the EARLIEST offset of consolidating diskless topics to avoid querying the control plane on every request.

  * Type: boolean
  * Default: true
  * Importance: low

``consume.cross.tier.log.start.cache.ttl.ms``
  Time to live in milliseconds for an entry in the cross-tier log start offset cache. A stale entry can only ever be too low (the safe direction), so this only bounds how quickly a retention advance becomes visible from non-leader brokers.

  * Type: int
  * Default: 10000 (10 seconds)
  * Valid Values: [1,...]
  * Importance: low

``cross.tier.log.start.report.interval.ms``
  The interval with which the broker flushes buffered cross-tier (remote) log start offset reports of consolidating diskless partitions to the control plane. The leader's RemoteLogManager reports the offset synchronously before it deletes expired remote segments, so this interval doesn't affect that report. It only applies to reports buffered through CrossTierLogStartReporter.enqueue, which the broker doesn't call in production.

  * Type: int
  * Default: 1000 (1 second)
  * Valid Values: [1,...]
  * Importance: low

``fetch.data.thread.pool.size``
  Thread pool size to concurrently fetch data files from remote storage

  * Type: int
  * Default: 32
  * Valid Values: [1,...]
  * Importance: low

``fetch.find.batches.max.per.partition``
  The maximum number of batches to find per partition when processing a fetch request. A value of 0 removes the cap and returns all eligible batches per partition. This is a per-partition batch count, not a byte size. fetch.max.bytes and the consumer's max.partition.fetch.bytes are the byte budgets for a fetch, so this cap bounds the control-plane batch scan and the object GET fan-out when batches are small. The default of 1024 covers a full partition response (about 16 MiB at 16 KiB batches) while capping the scan on deep partitions of many small batches; a deeper backlog drains over successive fetches. Consolidation has separate settings under diskless.consolidation.

  * Type: int
  * Default: 1024
  * Valid Values: [0,...]
  * Importance: low

``fetch.hedge.total.time.threshold.ms``
  Total time threshold in milliseconds to trigger a hedge request. When a storage fetch has not completed within this threshold, a competing hedge request is submitted. The first request to complete wins; the other continues in the background and its result is ignored. Set to 0 to disable total-time-based hedging. When both hedging thresholds are enabled, this value must be strictly greater than fetch.hedge.ttfb.threshold.ms. Capacity impact: hedges submit to the same executor as primaries (fetch.data.thread.pool.size for hot path, fetch.lagging.consumer.thread.pool.size for cold path). Normal case: only tail-latency requests (exceeding threshold) trigger hedges -- typically <5% of traffic. Worst case: if all in-flight requests exceed the threshold, effective storage GET rate doubles (one primary + one hedge per request), bounded by executor thread pool + queue capacity. Monitor HedgeRequestRate to detect excessive hedging. If hedge rate is too high, increase this threshold.

  * Type: long
  * Default: 0
  * Valid Values: [0,...]
  * Importance: low

``fetch.hedge.ttfb.threshold.ms``
  Time-to-first-byte threshold in milliseconds to trigger a hedge request. When a storage fetch has not received its first byte within this threshold, a competing hedge request is submitted. This catches stuck connections early, before the total-time threshold. Set to 0 to disable TTFB-based hedging. When both hedging thresholds are enabled, fetch.hedge.total.time.threshold.ms must be strictly greater than this value.

  * Type: long
  * Default: 0
  * Valid Values: [0,...]
  * Importance: low

``fetch.lagging.consumer.max.objects.per.fetch``
  Maximum number of distinct cold storage objects admitted per lagging consumer fetch request. Set to -1 (default) to size automatically as min(fetch.lagging.consumer.thread.pool.size * 16, queueCapacity / 2), further bounded by fetch.lagging.consumer.request.rate.limit when that limit is positive (keeping each fetch within roughly one second of rate-limited GETs). Set a positive integer (>= 1) to override the static cap explicitly without resizing the lagging thread pool (still bounded by half the queue capacity and live remaining queue headroom). Consolidation fetches and hot-path objects are exempt. Value 0 is invalid.

  * Type: int
  * Default: -1
  * Valid Values: [-1,...]
  * Importance: low

``fetch.lagging.consumer.thread.pool.size``
  Thread pool size for lagging consumer fetch requests (consumers reading old data). Set to 0 to disable the lagging consumer feature (all requests will use the recent data path). The default value of 16 is designed as approximately half of the default fetch.data.thread.pool.size (32), providing sufficient capacity for typical cold storage access patterns while leaving headroom for the hot path. The queue capacity is automatically set to thread.pool.size * 100, providing burst buffering (for example, 16 threads = 1600 queue capacity); the drain time depends on storage latency and load. Tune based on lagging consumer SLA and expected load patterns.

  * Type: int
  * Default: 16
  * Valid Values: [0,...]
  * Importance: low

``fetch.metadata.thread.pool.size``
  Thread pool size to concurrently fetch metadata from batch coordinator. Note: This executor is shared between hot and cold path requests. The hot/cold path separation only applies to data fetching (after metadata is retrieved). A burst of lagging consumer requests can still compete with recent consumer requests at the metadata layer. For workloads with significant lagging consumer traffic, consider increasing this value proportionally to the combined fetch.data.thread.pool.size + fetch.lagging.consumer.thread.pool.size to prevent metadata fetching from becoming a bottleneck in mixed hot/cold workloads.

  * Type: int
  * Default: 8
  * Valid Values: [1,...]
  * Importance: low

``fetch.offset.thread.pool.size``
  Thread pool size to concurrently resolve ListOffsets requests against the batch coordinator. The queue capacity is thread.pool.size * 100; a ListOffsets request that arrives when the queue is full fails immediately with a retriable REQUEST_TIMED_OUT error.

  * Type: int
  * Default: 8
  * Valid Values: [1,...]
  * Importance: low

``file.cleaner.interval.ms``
  The interval with which to clean up files marked for deletion. Together with file.cleaner.max.files.per.cycle, this interval sets the rate at which files marked for deletion drain.

  * Type: int
  * Default: 120000 (2 minutes)
  * Valid Values: [1,...]
  * Importance: low

``file.cleaner.max.files.per.cycle``
  The maximum number of files a single file cleaning cycle may delete, per broker. Bounds both the control-plane query and the object-storage delete volume, so it also paces deletes: the per-broker delete rate is at most this value divided by file.cleaner.interval.ms, and every broker runs its own cleaner. Keep it above the number of files that can be marked between two cycles, otherwise the backlog grows; 0 means unbounded.

  * Type: int
  * Default: 20000
  * Valid Values: [0,...]
  * Importance: low

``file.cleaner.retention.period.ms``
  The retention period for files marked for deletion.

  * Type: int
  * Default: 60000 (1 minute)
  * Valid Values: [1,...]
  * Importance: low

``object.key.log.prefix.masked``
  Whether to log full object key path, or mask the prefix.

  * Type: boolean
  * Default: false
  * Importance: low

``partition.rate.window.ms``
  The interval with which the broker snapshots the client bytes in and bytes out rate of each partition for the PartitionBytesInRate and PartitionBytesOutRate metrics. A partition with no client traffic during the interval is idle. A longer interval smooths sporadic traffic but delays changes in the metrics.

  * Type: int
  * Default: 60000 (1 minute)
  * Valid Values: [1000,...]
  * Importance: low

``produce.commit.backlog.max.files``
  The maximum number of uploaded files that may wait for their commit to the control plane, per broker. Once the backlog reaches it, the broker refuses new diskless produce requests with NOT_ENOUGH_REPLICAS until a commit finishes, and it never writes a refused request. Commits run on one thread, so a healthy broker keeps only a file or two waiting, and reaching the limit means the control plane has stopped completing commits. 0 disables the limit.

  * Type: int
  * Default: 16
  * Valid Values: [0,...]
  * Importance: low

``produce.upload.thread.pool.size``
  Thread pool size to concurrently upload files to remote storage

  * Type: int
  * Default: 8
  * Valid Values: [1,...]
  * Importance: low

``retention.enforcement.interval.ms``
  The interval with which to enforce retention policies on a partition. This interval is approximate, because each scheduling event is randomized. The retention enforcement mechanism also takes into account the total number of brokers in the cluster: the more brokers, the less frequently each one of them enforces retention policy. Together with retention.enforcement.max.batches.per.request, this bounds the sustained deletion capacity per partition, which must exceed the partition's batch creation rate or retention falls behind.

  * Type: int
  * Default: 60000 (1 minute)
  * Valid Values: [1,...]
  * Importance: low

``retention.enforcement.max.batches.per.request``
  The maximum number of batches to delete per partition when enforcing retention. A value of 0 means all eligible batches are deleted in one request, which makes the retention boundary scan proportional to the partition depth and can impact control-plane performance on very deep partitions. A positive value bounds both the boundary scan and the delete to that many batches per pass, so a deep backlog drains over successive enforcement cycles instead of one unbounded request. It should exceed the per-interval batch creation rate: capacity is this value per retention.enforcement.interval.ms. Together, the defaults sustain up to 33 batches/s per partition; a higher batch-row rate needs a proportionally higher value here or a shorter retention.enforcement.interval.ms.

  * Type: int
  * Default: 2000
  * Valid Values: [0,...]
  * Importance: low

``storage.backend.class.path``
  Classpath for loading the storage backend in an isolated child-first classloader. Supports path-separator-delimited entries and trailing '/*' wildcards. When unset, Inkless checks the broker classpath first and falls back to the bundled storage backend plugin directory.

  * Type: string
  * Default: null
  * Importance: low

``topic.purger.interval.ms``
  The interval with which to drain batches from soft-deleted diskless logs. DELETE_TOPICS returns after the controller stamps the logs. This interval and topic.purger.max.batches.per.cycle set how fast brokers reclaim those rows. Every broker runs its own purger.

  * Type: int
  * Default: 60000 (1 minute)
  * Valid Values: [1,...]
  * Importance: low

``topic.purger.max.batches.per.cycle``
  The maximum number of batches a single topic purge cycle may delete, per broker. The same bound applies to empty soft-deleted logs dropped in that cycle. The per-broker drain rate is at most this value divided by topic.purger.interval.ms, and every broker runs its own purger. With the defaults that is 20000 batches per broker per minute. A deleted topic's objects stay until the purger marks the files and FileCleaner passes file.cleaner.retention.period.ms. Each cycle is one transaction. 0 drains every remaining batch in that transaction and holds back autovacuum on the control-plane database until it commits. Use 0 only in tests or a maintenance window.

  * Type: int
  * Default: 20000
  * Valid Values: [0,...]
  * Importance: low



-----------------
InMemoryControlPlaneConfig
-----------------
Under ``inkless.control.plane.``



-----------------
PostgresControlPlaneConfig
-----------------
Under ``inkless.control.plane.``

``connection.string``
  PostgreSQL connection string

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``username``
  Username

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``password``
  Password

  * Type: password
  * Default: null
  * Importance: high

``batch.coalescing.enabled``
  When true, commit_file_v2 is used to collapse contiguous same-partition batch runs into a single batches row.

  * Type: boolean
  * Default: true
  * Importance: medium

``commit.circuit.breaker.failure.threshold``
  Number of consecutive connectivity or timeout failures on file commits before the commit circuit breaker opens. While it is open, the broker refuses diskless produce requests before buffering or uploading them, so a database that is down doesn't leave uploaded objects that no commit references. 0 disables the breaker.

  * Type: int
  * Default: 3
  * Valid Values: [0,...]
  * Importance: medium

``commit.circuit.breaker.probe.interval.ms``
  Delay in milliseconds between background SELECT 1 probes against the write database while the commit circuit breaker is open. The first successful probe closes the breaker, so this bounds how long produce requests stay refused after the database recovers.

  * Type: long
  * Default: 1000 (1 second)
  * Valid Values: [100,...]
  * Importance: medium

``connection.pool.timeout.ms``
  Maximum time in milliseconds to wait for a PostgreSQL connection from the pool.

  * Type: long
  * Default: 5000 (5 seconds)
  * Valid Values: [250,...]
  * Importance: medium

``max.connections``
  Maximum number of connections to the database

  * Type: int
  * Default: 10
  * Valid Values: [1,...]
  * Importance: medium

``socket.timeout.ms``
  Maximum time in milliseconds to wait for PostgreSQL socket reads.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium

``standby.circuit.breaker.failure.threshold``
  Number of consecutive standby connectivity or timeout failures before the standby circuit breaker opens and routes findBatches calls directly to the primary read pool.

  * Type: int
  * Default: 3
  * Valid Values: [1,...]
  * Importance: medium

``standby.circuit.breaker.probe.interval.ms``
  Delay in milliseconds between background SELECT 1 probes against the standby database while the standby circuit breaker is open.

  * Type: long
  * Default: 10000 (10 seconds)
  * Valid Values: [1000,...]
  * Importance: medium

``standby.fallback.max.concurrent``
  Maximum number of concurrent primary findBatches calls for standby confirmation and fallback. Caps findBatches fail-fast so confirmation and fallback bursts don't starve listOffsets, getCrossTierLogStart, and getProducerState on the read.primary pool. When set to 0, defaults to 90% of read.primary.max.connections (at least 1), reserving the remaining headroom for non-findBatches reads.

  * Type: int
  * Default: 0
  * Valid Values: [0,...]
  * Importance: medium

``tcp.connect.timeout.ms``
  Maximum time in milliseconds to establish a PostgreSQL TCP connection.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium

``migration.timeout.ms``
  Maximum time in milliseconds that schema migration may spend waiting on the database, applied both to socket reads and to the wait for the migration advisory lock another broker may be holding. Distinct from socket.timeout.ms, which bounds ordinary queries: a migration that builds an index on a populated table legitimately runs far longer than a query, so bounding it at the query timeout would kill it part-way through.

  * Type: long
  * Default: 300000 (5 minutes)
  * Valid Values: [1000,...]
  * Importance: low



-----------------
PostgresControlPlaneConfig - read overrides
-----------------
Under ``inkless.control.plane.read.``

``connection.string``
  PostgreSQL connection string

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``username``
  Username

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``password``
  Password

  * Type: password
  * Default: null
  * Importance: high

``connection.pool.timeout.ms``
  Maximum time in milliseconds to wait for a PostgreSQL connection from the pool.

  * Type: long
  * Default: 5000 (5 seconds)
  * Valid Values: [250,...]
  * Importance: medium

``max.connections``
  Maximum number of connections to the database

  * Type: int
  * Default: 10
  * Valid Values: [1,...]
  * Importance: medium

``socket.timeout.ms``
  Maximum time in milliseconds to wait for PostgreSQL socket reads.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium

``tcp.connect.timeout.ms``
  Maximum time in milliseconds to establish a PostgreSQL TCP connection.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium



-----------------
PostgresControlPlaneConfig - read primary overrides
-----------------
Under ``inkless.control.plane.read.primary.``

``connection.string``
  PostgreSQL connection string

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``username``
  Username

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``password``
  Password

  * Type: password
  * Default: null
  * Importance: high

``connection.pool.timeout.ms``
  Maximum time in milliseconds to wait for a PostgreSQL connection from the pool.

  * Type: long
  * Default: 5000 (5 seconds)
  * Valid Values: [250,...]
  * Importance: medium

``max.connections``
  Maximum number of connections to the database

  * Type: int
  * Default: 10
  * Valid Values: [1,...]
  * Importance: medium

``socket.timeout.ms``
  Maximum time in milliseconds to wait for PostgreSQL socket reads.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium

``tcp.connect.timeout.ms``
  Maximum time in milliseconds to establish a PostgreSQL TCP connection.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium



-----------------
PostgresControlPlaneConfig - write overrides
-----------------
Under ``inkless.control.plane.write.``

``connection.string``
  PostgreSQL connection string

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``username``
  Username

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``password``
  Password

  * Type: password
  * Default: null
  * Importance: high

``connection.pool.timeout.ms``
  Maximum time in milliseconds to wait for a PostgreSQL connection from the pool.

  * Type: long
  * Default: 5000 (5 seconds)
  * Valid Values: [250,...]
  * Importance: medium

``max.connections``
  Maximum number of connections to the database

  * Type: int
  * Default: 10
  * Valid Values: [1,...]
  * Importance: medium

``socket.timeout.ms``
  Maximum time in milliseconds to wait for PostgreSQL socket reads.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium

``tcp.connect.timeout.ms``
  Maximum time in milliseconds to establish a PostgreSQL TCP connection.

  * Type: int
  * Default: 5000 (5 seconds)
  * Valid Values: [1,...]
  * Importance: medium



-----------------
AzureBlobStorageConfig
-----------------
Under ``inkless.storage.``

``azure.container.name``
  Azure container to store log segments

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``azure.account.name``
  Azure account name

  * Type: string
  * Default: null
  * Valid Values: null or non-empty string
  * Importance: high

``azure.account.key``
  Azure account key

  * Type: password
  * Default: null
  * Valid Values: null or Non-empty password text
  * Importance: medium

``azure.connection.string``
  Azure connection string. Cannot be used together with azure.account.name, azure.account.key, and azure.endpoint.url

  * Type: password
  * Default: null
  * Valid Values: null or Non-empty password text
  * Importance: medium

``azure.sas.token``
  Azure SAS token

  * Type: password
  * Default: null
  * Valid Values: null or Non-empty password text
  * Importance: medium

``azure.upload.block.size``
  Size of blocks to use when uploading objects to Azure

  * Type: int
  * Default: 5242880
  * Valid Values: [102400,...,2147483647]
  * Importance: medium

``azure.endpoint.url``
  Custom Azure Blob Storage endpoint URL

  * Type: string
  * Default: null
  * Valid Values: null or Valid URL as defined in rfc2396
  * Importance: low



-----------------
GcsStorageConfig
-----------------
Under ``inkless.storage.``

``gcs.bucket.name``
  GCS bucket to store log segments

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``gcs.credentials.default``
  Use the default GCP credentials. Cannot be set together with "gcs.credentials.json" or "gcs.credentials.path"

  * Type: boolean
  * Default: null
  * Importance: medium

``gcs.credentials.json``
  GCP credentials as a JSON string. Cannot be set together with "gcs.credentials.path" or "gcs.credentials.default"

  * Type: password
  * Default: null
  * Valid Values: Non-empty password text
  * Importance: medium

``gcs.credentials.path``
  The path to a GCP credentials file. This can be standard GCP credentials format, or JSON with a single `access_token` field containing the access token with limited lifetime obtained from Google Authorization Server. Cannot be set together with "gcs.credentials.json" or "gcs.credentials.default"

  * Type: string
  * Default: null
  * Valid Values: non-empty string
  * Importance: medium

``gcs.connect.timeout``
  GCS connection establishment timeout in milliseconds.

  * Type: long
  * Default: 2000
  * Valid Values: [1,...,2147483647]
  * Importance: low

``gcs.endpoint.url``
  Custom GCS endpoint URL. To be used with custom GCS-compatible backends.

  * Type: string
  * Default: null
  * Valid Values: Valid URL as defined in rfc2396
  * Importance: low

``gcs.read.timeout``
  GCS response read timeout in milliseconds. Bounds each socket read of a response, not the whole request: connection setup is bounded by gcs.connect.timeout, request-body writes are not covered, and a response that arrives in several reads can take longer. Whether a timed out read ends the operation depends on how the GCS client classifies the request. A read and a resumable upload's chunk write are idempotent, so the client retries them under its own retry budget and this value bounds an attempt rather than the operation. A single-request upload and a resumable session initiate are not retried, so for those it bounds the attempt that inkless.produce.max.upload.attempts then counts.

  * Type: long
  * Default: 1000
  * Valid Values: [1,...,2147483647]
  * Importance: low



-----------------
S3StorageConfig
-----------------
Under ``inkless.storage.``

``s3.bucket.name``
  S3 bucket to store log segments

  * Type: string
  * Valid Values: non-empty string
  * Importance: high

``s3.region``
  AWS region where S3 bucket is placed

  * Type: string
  * Importance: medium

``aws.access.key.id``
  AWS access key ID. To be used when static credentials are provided.

  * Type: password
  * Default: null
  * Valid Values: Non-empty password text
  * Importance: medium

``aws.checksum.check.enabled``
  This property is used to enable checksum validation done by AWS library. When set to "false", there will be no validation. It is disabled by default as Kafka already validates integrity of the files.

  * Type: boolean
  * Default: false
  * Importance: medium

``aws.credentials.file``
  This property is used to define a file where credentials are defined. The file must contain AWS credentials in the format as those would be in the properties file: inkless.storage.aws.access.key.id=, inkless.storage.aws.secret.access.key=, and inkless.storage.aws.session.token=.The file might be updated during process life cycle, and the credentials will be reloaded from the file.

  * Type: string
  * Default: null
  * Importance: medium

``aws.secret.access.key``
  AWS secret access key. To be used when static credentials are provided.

  * Type: password
  * Default: null
  * Valid Values: Non-empty password text
  * Importance: medium

``aws.session.token``
  The AWS session token. Retrieved from an AWS token service, used for authenticating that this user has received temporary permission to access some resource.

  * Type: password
  * Default: null
  * Valid Values: Non-empty password text
  * Importance: medium

``aws.certificate.check.enabled``
  This property is used to enable SSL certificate checking for AWS services. When set to "false", the SSL certificate checking for AWS services will be bypassed. Use with caution and always only in a test environment, as disabling certificate lead the storage to be vulnerable to man-in-the-middle attacks.

  * Type: boolean
  * Default: true
  * Importance: low

``aws.credentials.provider.class``
  AWS credentials provider. If not set, AWS SDK uses the default software.amazon.awssdk.auth.credentials.AwsCredentialsProviderChain

  * Type: class
  * Default: null
  * Valid Values: Any implementation of software.amazon.awssdk.auth.credentials.AwsCredentialsProvider
  * Importance: low

``aws.http.max.connections``
  This max number of HTTP connections to keep in the client pool.

  * Type: int
  * Default: 150
  * Valid Values: [50,...]
  * Importance: low

``s3.api.call.attempt.timeout``
  AWS S3 API call attempt (single retry) timeout in milliseconds

  * Type: long
  * Default: 1000
  * Valid Values: [1,...]
  * Importance: low

``s3.api.call.timeout``
  AWS S3 API call timeout in milliseconds, including all retries

  * Type: long
  * Default: 2000
  * Valid Values: [1,...]
  * Importance: low

``s3.endpoint.url``
  Custom S3 endpoint URL. To be used with custom S3-compatible backends (e.g. minio).

  * Type: string
  * Default: null
  * Valid Values: Valid URL as defined in rfc2396
  * Importance: low

``s3.path.style.access.enabled``
  Whether to use path style access or virtual hosts. By default, empty value means S3 library will auto-detect. Amazon S3 uses virtual hosts by default (true), but other S3-compatible backends may differ (e.g. minio).

  * Type: boolean
  * Default: null
  * Importance: low

``s3.retry.mode``
  AWS SDK retry mode for S3 requests. 'standard' uses exponential backoff with a retry quota and no client-side rate limiter. 'adaptive_v2' adds a client-side token bucket that delays calls after throttling.

  * Type: string
  * Default: standard
  * Valid Values: (case insensitive) [STANDARD, ADAPTIVE_V2]
  * Importance: low



