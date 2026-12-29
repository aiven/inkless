# Inkless Changelog

Detailed, per-increment log of Inkless changes. Each section covers one Inkless
iteration (`inkless-release-<N-1>` -> `inkless-release-<N>`) and lists the
mainline commits plus operator-facing config and metric changes.

- For release artifacts (Docker images, binaries), see [RELEASES.md](RELEASES.md).
- For how versions work, see [VERSIONING-STRATEGY.md](VERSIONING-STRATEGY.md).
- GitHub release notes are a **curated summary** of these entries (features and
  fixes plus config/metric changes; chores, tests, and docs are dropped).

## How this file is produced

Entries are generated from git and the auto-generated docs, then curated:

- **Commits** come from `git log --first-parent --no-merges` between the two
  release tags, categorized by conventional-commit type. `--first-parent`
  excludes the individual upstream commits pulled in by `apache/kafka` merge
  commits.
- **Config changes** are diffed from [`docs/inkless/configs.rst`] (reliable).
- **Postgres schema changes** are the Flyway migration files added under
  `storage/inkless/src/main/resources/db/migration`, annotated with the blocking
  DDL each one runs. A control-plane migration that takes a table-level lock
  blocks the produce path while it runs, so the entry carries the migration
  header's guidance - notably whether the DDL can be run `CONCURRENTLY` before
  the upgrade instead.
- **Metric changes** are diffed from [`docs/inkless/metrics.rst`]. This file is
  produced by a hand-maintained registry list in `MetricsDocs.main()`, so a
  delta can reflect documentation catch-up rather than a newly shipped metric
  (see the 0.39 note). Metric deltas are always curated before publishing.
- **Upstream syncs** are detected from `apache/kafka` merge commits in the range
  and a [`gradle.properties`] version delta; when `main`'s Kafka development base
  moves, it is noted as a blockquote under the increment heading.
- **Links**: the release heading links its tags, and PR numbers and migration
  files link to GitHub. The link definitions are at the end of each increment.
  Internal Jira keys stay plain text.

Regenerate a draft with the `inkless-changelog` skill (or run it directly):

```bash
.ai-agents/skills/inkless-changelog/gen-changelog.py --version <N>            # detailed entry
.ai-agents/skills/inkless-changelog/gen-changelog.py --version <N> --summary  # release-notes summary
```

[`docs/inkless/configs.rst`]: configs.rst
[`docs/inkless/metrics.rst`]: metrics.rst
[`gradle.properties`]: ../../gradle.properties

---

## [0.53][inkless-release-0.53] (Kafka [4.1.2][inkless-4.1.2-0.53], [4.2.2][inkless-4.2.2-0.53], [4.3.2][inkless-4.3.2-0.53], [4.4.0][inkless-4.4.0-0.53])

> Upstream sync: main development base moved to Kafka 4.4.0-SNAPSHOT (from 4.3.0-SNAPSHOT) with the sync merge [#897]. This increment is the first release of [inkless-4.4] (Kafka 4.4.0).

### Features
- (inkless:control-plane) add standby circuit breaker with primary fallback [KC-858] ([#910])
- (inkless:switch) elect a chosen replica in phase 1 of the classic-to-diskless switch [KC-717] ([#882])

### Fixes
- (inkless:switch) advance the leader's local log start past the seal on DeleteRecords [KC-880] ([#927])
- (inkless:ci) limit main cache writers and run validate in parallel with tests ([#933])
- (inkless:test) query topic state from a controller host in switch tests ([#917])
- (inkless:switch) keep DeleteRecords below the log start from regressing EARLIEST [KC-879] ([#916])
- (inkless:docker) bump the tiered-storage plugin to 1.2.1 in images ([#928])
- (inkless:test) eliminate races in how KRaft propagates topic metadata to integration tests ([#921])
- (inkless:consolidation) skip the diskless supplement when the local read ends mid-batch [KC-876] ([#911])
- (inkless:test) test the inkless tag suffix without the baked version file ([#922])
- (inkless:sync) name the release branch in the upstream merge commit title ([#919])
- (inkless:s3) switch default S3 retry mode to standard and record call-level timeouts [KC-874] ([#915])
- (inkless:control-plane) guard against stale PostgreSQL standby reads [KC-859] ([#906])
- (inkless:switch) skip partitions in phase 1 in the consolidated log pruner [KC-878] ([#908])
- (inkless:switch) rebuild a follower below the seal when the leader's local log starts past it [KC-872] ([#905])
- (inkless:test) load `inkless_produce_consume_test` without the Antithesis SDK ([#887])
- (inkless:consolidation) don't supplement an empty local read of a consolidating partition [KC-848] ([#907])
- (inkless:switch) reject DeleteRecords while the switch is pending or in phase 1 [KC-867] ([#903])
- (inkless:switch) return a diskless leader epoch with a diskless offset in ListOffsets [KC-865] ([#900])
- (inkless:metadata) prefer controller leader for managed replicas [KC-869] ([#898])
- (inkless:switch) answer OffsetsForLeaderEpoch on in-sync followers while the switch is pending [KC-870] ([#904])
- (inkless:switch) don't answer a classic epoch from a log that ends below the seal [KC-866] ([#901])
- (inkless:controller) reject a topic type flag that isn't true or false ([#899])
- (inkless:switch) stamp the diskless leader epoch on consumer fetches of a switched partition [KC-852] ([#896])
- (inkless:ci) skip push runs on release-prep branches ([#894])

### Tests
- (inkless) speed up Postgres test setup and cluster test poll intervals ([#924])
- (inkless:control-plane) wait for topic metadata before describing it [KC-855] ([#895])
- (inkless:switch) pause at each switch step before injecting faults [KC-838] ([#885])

### Docs
- (inkless:switch) document how to move local logs past the old seal after lower-seal [KC-837] ([#889])

### Chores
- (inkless:ci) add one result job for branch rules ([#918])
- (ci) skip CI Complete and Pull Request Reviewed outside apache/kafka ([#909])

### CI
- (inkless) tighten upstream CI triggers and build edge tarball once ([#926])
- (inkless) fix Gradle caching, add PR cancellation, and shard tests ([#923])
- add Dependabot for the inkless module dependencies ([#913])

### Upgrade notes
- The default of `inkless.storage.s3.retry.mode` is `standard`. Before this release, the S3 client always used the AWS SDK `ADAPTIVE_V2` mode. With the bounded `s3.api.call.timeout` default of 2000 ms, its client-side token bucket can lock the client out after S3 throttling until the broker restarts. To keep the old behavior, set `inkless.storage.s3.retry.mode=adaptive_v2`. The per-role keys, such as `inkless.storage.fetch.s3.retry.mode`, override it for one client ([#915]).
- The standby protection of [#906] and [#910] is opt-in. It turns on only when you configure both the `inkless.control.plane.read.*` standby pool and the new `inkless.control.plane.read.primary.*` pool. Without `read.primary.*`, reads behave as before.

### Config & metric changes
- config added: `inkless.storage.s3.retry.mode` (default `standard`, valid values `standard` and `adaptive_v2`, case-insensitive) ([#915]).
- config added: the `inkless.control.plane.read.primary.*` pool, with `connection.string`, `username`, `password`, `connection.pool.timeout.ms` (default 5000), `max.connections` (default 10), `socket.timeout.ms` (default 5000), and `tcp.connect.timeout.ms` (default 5000). The control plane routes `listOffsets`, `getCrossTierLogStart`, and `getProducerState` to this pool, and confirms on it each `OFFSET_OUT_OF_RANGE` past the high watermark that the standby returns. `connection.string` is reconfigurable at runtime ([#906]).
- config added: `inkless.control.plane.standby.fallback.max.concurrent` (default 0, which means 90% of `read.primary.max.connections`, at least 1). It caps the concurrent `findBatches` confirmations and fallbacks on the primary read pool ([#906]).
- config added: `inkless.control.plane.standby.circuit.breaker.failure.threshold` (default 3) and `inkless.control.plane.standby.circuit.breaker.probe.interval.ms` (default 10000). After that many consecutive standby connectivity failures, the breaker routes `findBatches` to the primary read pool and probes the standby until it recovers ([#910]).
- metrics added on `PostgresControlPlane`: `FindBatchesPrimaryQueryTime`, `FindBatchesPrimaryConfirmRate`, `FindBatchesPrimaryOverrideRate`, `FindBatchesPrimaryConfirmFailureRate`, and `PrimaryReadLimitRejectedRate` ([#906]), and `StandbyCircuitOpen`, `StandbyFallbackRate`, and `StandbyFallbackFailureRate` ([#910]).
- metric changed: the S3 `configured-timeout-errors` count now includes call-level `ApiCallTimeoutException` failures, such as a timeout during a backoff wait before any HTTP attempt ([#915]).

### Postgres schema changes
- migration added: [`V33__Floor_cross_tier_log_start.sql`]. It replaces the `advance_cross_tier_log_start_v1` function so that a DeleteRecords below the log start can't store a cross-tier log start below the current EARLIEST. It takes no table lock ([#916]).

[#897]: https://github.com/aiven/inkless/pull/897
[inkless-4.4]: https://github.com/aiven/inkless/tree/inkless-4.4
[#910]: https://github.com/aiven/inkless/pull/910
[#882]: https://github.com/aiven/inkless/pull/882
[#927]: https://github.com/aiven/inkless/pull/927
[#933]: https://github.com/aiven/inkless/pull/933
[#917]: https://github.com/aiven/inkless/pull/917
[#916]: https://github.com/aiven/inkless/pull/916
[#928]: https://github.com/aiven/inkless/pull/928
[#921]: https://github.com/aiven/inkless/pull/921
[#911]: https://github.com/aiven/inkless/pull/911
[#922]: https://github.com/aiven/inkless/pull/922
[#919]: https://github.com/aiven/inkless/pull/919
[#915]: https://github.com/aiven/inkless/pull/915
[#906]: https://github.com/aiven/inkless/pull/906
[#908]: https://github.com/aiven/inkless/pull/908
[#905]: https://github.com/aiven/inkless/pull/905
[#887]: https://github.com/aiven/inkless/pull/887
[#907]: https://github.com/aiven/inkless/pull/907
[#903]: https://github.com/aiven/inkless/pull/903
[#900]: https://github.com/aiven/inkless/pull/900
[#898]: https://github.com/aiven/inkless/pull/898
[#904]: https://github.com/aiven/inkless/pull/904
[#901]: https://github.com/aiven/inkless/pull/901
[#899]: https://github.com/aiven/inkless/pull/899
[#896]: https://github.com/aiven/inkless/pull/896
[#894]: https://github.com/aiven/inkless/pull/894
[#924]: https://github.com/aiven/inkless/pull/924
[#895]: https://github.com/aiven/inkless/pull/895
[#885]: https://github.com/aiven/inkless/pull/885
[#889]: https://github.com/aiven/inkless/pull/889
[#918]: https://github.com/aiven/inkless/pull/918
[#909]: https://github.com/aiven/inkless/pull/909
[#926]: https://github.com/aiven/inkless/pull/926
[#923]: https://github.com/aiven/inkless/pull/923
[#913]: https://github.com/aiven/inkless/pull/913
[`V33__Floor_cross_tier_log_start.sql`]: ../../storage/inkless/src/main/resources/db/migration/V33__Floor_cross_tier_log_start.sql
[inkless-release-0.53]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.53
[inkless-4.1.2-0.53]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.53
[inkless-4.2.2-0.53]: https://github.com/aiven/inkless/tree/inkless-4.2.2-0.53
[inkless-4.3.2-0.53]: https://github.com/aiven/inkless/tree/inkless-4.3.2-0.53
[inkless-4.4.0-0.53]: https://github.com/aiven/inkless/tree/inkless-4.4.0-0.53

---

## [0.52][inkless-release-0.52] (Kafka [4.1.2][inkless-4.1.2-0.52], [4.2.2][inkless-4.2.2-0.52], [4.3.2][inkless-4.3.2-0.52])

### Features
- (inkless:metrics) publish partition rate distributions per broker [KC-766] ([#878])
- (inkless:storage) add per-role storage config overrides ([#879])

### Fixes
- (inkless:switch) seal and register a pending partition in the first delta after a restart [KC-752] ([#877])
- (inkless:switch) print partitions whose ListOffsets fails in topic switch state [KC-840] ([#881])
- (inkless:switch) keep a failing partition from stalling the diskless log init of others [KC-748] [KC-750] [KC-757] ([#876])
- (inkless:switch) skip ISR expansion while a phase 1 leader's log ends below the seal [KC-773] ([#880])
- (inkless:switch) end open transactions only on the leader at the switch [KC-753] ([#874])
- (inkless:switch) serve pending ListOffsets from the classic log and defer lookups past a stale high watermark [KC-756] [KC-763] ([#873])
- (inkless:delete) skip the ticks of the file cleaner during backoff instead of sleeping [KC-349] ([#795])
- (inkless:build) omit `commitId` in `make build_release` outside git ([#856])
- (inkless:switch) defer timestamp ListOffsets below the diskless log start [KC-761] ([#870])
- (inkless:release) add an upstream sync to a published release ([#865])
- (inkless:switch) cap tiered reads at the seal [KC-739] ([#867])
- (inkless:switch) advance a follower's high watermark to the seal when it applies the seal ([#866])
- (inkless:switch) recreate phase 2 replicas that don't hold the committed classic prefix [KC-702] ([#857])
- (inkless:consolidation) keep diskless leader epoch across leader changes [KC-727] ([#864])
- (inkless:switch) route pending-upload offsets to the classic log ([#861])
- (inkless:ci) continue when the Env step can't dump the GitHub context ([#862])

### Refactors
- (inkless:switch) replace the seal and repair commands with rearm and lower-seal ([#872])

### Performance
- (inkless:metadata) read topic type flags without copying the topic config ([#875])

### Tests
- (inkless:switch) run switch system tests with consolidation and cover faults before phase 2 [KC-747] ([#869])

### Docs
- (inkless:switch) describe the last-known-leader election in phase 1 [KC-759] ([#871])
- (inkless:sync) merge release sync PRs with a merge commit ([#860])
- (inkless:release) add 0.51 changelog and cherry-pick sessions ([#858])

### CI
- (inkless) raise the test step timeout to 40 minutes ([#893])
- (inkless:system-tests) split the nightly ducktape suite into parallel shards [KC-838] ([#886])

### Config & metric changes
- config added: `inkless.partition.rate.window.ms` (default 60000, 1 minute). It sets the snapshot interval of the partition rate metrics ([#878]).
- config added: per-role storage overrides `inkless.storage.<role>.*`, where the role is `fetch`, `produce`, or `background`. A role key overrides the shared `inkless.storage.*` key for that client. The `background` role, which serves file cleaner deletes and consolidation cold reads, defaults to `s3.api.call.timeout=30000`, `s3.api.call.attempt.timeout=10000`, and `gcs.read.timeout=10000`. [`configs.rst`] doesn't list the prefixed keys ([#879]).
- metrics added on `kafka.server:type=ReplicaManager,topicType="{topicType}"`: `PartitionBytesInRate{P50,P95,P99,P999,Max,Sum}`, `PartitionBytesOutRate{P50,P95,P99,P999,Max,Sum}`, `ActivePartitionsBytesIn`, `ActivePartitionsBytesOut`, and `HostedPartitions`. The same MBean with an `le` tag adds the `PartitionsByBytesInRate` and `PartitionsByBytesOutRate` buckets, and with a `role` tag adds `ActivePartitionsBytesOut` per role ([#878]).
- metrics removed: `PostgresControlPlane` `RepairDisklessLog{QueryRate,QueryTime,LastSuccessfulQueryAgeMs}`, with the `repair` command ([#872]).

### Postgres schema changes
- migration added: [`V32__Remove_repair_diskless_log.sql`]. It drops the `repair_diskless_log_v1` function and its request and response types. It takes no table lock ([#872]).

[#878]: https://github.com/aiven/inkless/pull/878
[#879]: https://github.com/aiven/inkless/pull/879
[#877]: https://github.com/aiven/inkless/pull/877
[#881]: https://github.com/aiven/inkless/pull/881
[#876]: https://github.com/aiven/inkless/pull/876
[#880]: https://github.com/aiven/inkless/pull/880
[#874]: https://github.com/aiven/inkless/pull/874
[#873]: https://github.com/aiven/inkless/pull/873
[#795]: https://github.com/aiven/inkless/pull/795
[#856]: https://github.com/aiven/inkless/pull/856
[#870]: https://github.com/aiven/inkless/pull/870
[#865]: https://github.com/aiven/inkless/pull/865
[#867]: https://github.com/aiven/inkless/pull/867
[#866]: https://github.com/aiven/inkless/pull/866
[#857]: https://github.com/aiven/inkless/pull/857
[#864]: https://github.com/aiven/inkless/pull/864
[#861]: https://github.com/aiven/inkless/pull/861
[#862]: https://github.com/aiven/inkless/pull/862
[#872]: https://github.com/aiven/inkless/pull/872
[#875]: https://github.com/aiven/inkless/pull/875
[#869]: https://github.com/aiven/inkless/pull/869
[#871]: https://github.com/aiven/inkless/pull/871
[#860]: https://github.com/aiven/inkless/pull/860
[#858]: https://github.com/aiven/inkless/pull/858
[#893]: https://github.com/aiven/inkless/pull/893
[#886]: https://github.com/aiven/inkless/pull/886
[`configs.rst`]: configs.rst
[`V32__Remove_repair_diskless_log.sql`]: ../../storage/inkless/src/main/resources/db/migration/V32__Remove_repair_diskless_log.sql
[inkless-release-0.52]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.52
[inkless-4.1.2-0.52]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.52
[inkless-4.2.2-0.52]: https://github.com/aiven/inkless/tree/inkless-4.2.2-0.52
[inkless-4.3.2-0.52]: https://github.com/aiven/inkless/tree/inkless-4.3.2-0.52

---

## [0.51][inkless-release-0.51] (Kafka [4.1.2][inkless-4.1.2-0.51], [4.2.2][inkless-4.2.2-0.51], [4.3.1][inkless-4.3.1-0.51])

### Features
- (inkless:switch) gate broker ISR shrink on the switch phase ([#841])
- (inkless:switch) gate consolidation on the switch phase ([#840])
- (inkless:consolidation) bound the WAL prune per request [KC-444] ([#843])
- (inkless:switch) detect classic-prefix upload and request the tiered flag [KC-588] ([#835])
- (inkless:controller) gate ISR, reassignment, and leader election on switch phase ([#833])
- (inkless:sync) label upstream sync PRs with `upstream` ([#829])

### Fixes
- (inkless:controller) skip the config record when the connection string of the control plane doesn't change ([#852])
- (inkless:controller) block unclean leader election in switch phase 1 [KC-636] ([#849])
- (inkless:consolidation) defer prefix reads on a rebuilding replica [KC-673] ([#847])
- (inkless:controller) validate remote storage on consolidated diskless creates ([#845])
- (inkless:metadata) route consolidating partitions with one replica to the replica [KC-651] ([#844])
- (inkless:controller) parse `diskless.enable` case-insensitively on topic creation ([#846])
- (inkless:controller) return a retriable error when the control plane is unavailable [KC-649] ([#839])
- (inkless:control-plane) read unavailableReason once in recordGatedCall [KC-624] ([#836])
- (inkless:control-plane) close the retired delegate before building its replacement [KC-630] ([#838])
- (inkless:controller) skip control plane calls for classic-only topic requests [KC-621] ([#832])
- (inkless:ai) update vale config ([#823])

### Tests
- (inkless:switch) run the stale high watermark promotion test in phase 2 [KC-721] ([#854])
- (inkless:control-plane) cover the availability gate across outages, restarts, and migration locks [KC-619] ([#850])
- (inkless) wait for the published first attempt in reconciler tests [KC-631] ([#837])
- (inkless:switch) check EARLIEST and remote expiration before the first prune [KC-581] ([#831])

### Docs
- (inkless:ai) ask for imports over fully qualified class names ([#842])
- (inkless) document and test the migration of untiered diskless topics ([#834])
- (inkless:release) add 0.50 changelog and cherry-pick sessions ([#830])

### Config & metric changes
- config added: `inkless.consolidation.cleanup.max.batches.per.request` (default 2000). It caps the batches that one consolidation cleanup request deletes per partition. A value of 0 removes the cap. With the default interval, the cap sustains about 33 batches per second per partition, and a backlog of 1,000,000 batches drains in about 8 hours ([#843]).
- config changed: the default of `inkless.consolidation.cleanup.interval.ms` drops from 300000 (5 minutes) to 60000 (1 minute), which matches `retention.enforcement.interval.ms` ([#843]).
- metric mbean added: `io.aiven.inkless.delete:type=ConsolidatedDisklessLogPruner`, attributes `ConsolidationPruneTotalBatchesDeleted`, `ConsolidationPruneTotalBytesDeleted`, and `ConsolidationPruneTotalTime`. The totals update only after a run completes. `ConsolidationPruneErrorRate` counts runs that fail with an exception ([#843]).
- metric added: `kafka.server:type=ReplicaManager,name=ConsolidationDeferredPrefixFetchRate`. It counts consumer fetches for which the broker returns `OFFSET_NOT_AVAILABLE` because its replica is rebuilding the tier state and can't read the prefix yet ([#847]).
- metric added: the per-partition gauge `ConsolidationTierRebuildRequests` counts each `OFFSET_MOVED_TO_TIERED_STORAGE` answer that starts a tier-state rebuild on the replica's broker. A retried rebuild counts again ([#847]).
- metric added: `kafka.controller:type=KafkaController,name=DisklessSwitchedPartitionsPendingUploadCount`. It counts switched partitions in phase 1, whose classic prefix isn't in remote storage yet ([#835]).
- [`metrics.rst`] now lists the `PruneDisklessLogs` attributes of `io.aiven.inkless.control_plane.postgres:type=PostgresControlPlane` (`PruneDisklessLogsQueryRate`, `PruneDisklessLogsQueryTime`, and `PruneDisklessLogsLastSuccessfulQueryAgeMs`). The broker already registered them, so only the documentation is new ([#843]).

### Postgres schema changes
- [`V31__Bound_prune_batches.sql`]: `CREATE TYPE prune_batches_below_highest_tiered_offset_response_v2` and `CREATE FUNCTION prune_batches_below_highest_tiered_offset_v2`. The migration adds a type and a function, takes no table lock, and doesn't need a `CONCURRENTLY` step. The v1 function stays, so brokers on 0.50 keep pruning during a rolling upgrade ([#843]).

### Upgrade notes
- The switch now has two phases. Phase 1 starts when the seal commits. In phase 1, the classic prefix exists only on the local logs of the ISR members, so the broker and controller keep the classic rules for that prefix:
  - Brokers shrink the ISR ([#841]).
  - Brokers don't consolidate the partition ([#840]).
  - The controller stages reassignments and requires an online log directory to elect a leader ([#833]).
  - The controller rejects unclean leader elections, including a cluster-level `unclean.leader.election.enable=true` ([#849]).

  Phase 2 starts when the leader confirms the prefix is in remote storage and the controller commits `classicPrefixInRemoteStorage` ([#835]). For more information, see "Switch phases" in [CLASSIC_TO_DISKLESS_SWITCH.md](CLASSIC_TO_DISKLESS_SWITCH.md).
- The controller rejects any change to the seal after it commits `classicPrefixInRemoteStorage`. `kafka-topic-switch.sh seal` reports that reason, including with `--dry-run` ([#833]).
- CreateTopics, DeleteTopics, and CreatePartitions return the retriable `KAFKA_STORAGE_ERROR` for the affected diskless topics when the control plane is unavailable. Earlier releases returned `UNKNOWN_SERVER_ERROR` ([#839]).
- With consolidation on, the controller validates new diskless topics as tiered topics. A create whose retention is below the broker `log.local.retention.ms` now fails at create time. Before, the create succeeded and every later AlterConfigs failed with `INVALID_CONFIG` ([#845]).
- [inkless-4.1] and [inkless-4.2] keep the four new `forceDeleteLocalSegmentsBelow` tests in the Scala `kafka.log.UnifiedLogTest`, because their Java `UnifiedLogTest` is a stub ([#840]). On [inkless-4.1], the SpotBugs exclude filter skips `SKIPPED_CLASS_TOO_BIG` for `kafka.server.ReplicaManager`, which grows past the analysis limit with [#847]. [inkless-4.1] also drops a stale `testcontainers` 1.20.3 entry that made its Testcontainers integration tests fail on the `ubuntu-26.04` runners. None of these build changes affects broker behavior.

[#841]: https://github.com/aiven/inkless/pull/841
[#840]: https://github.com/aiven/inkless/pull/840
[#843]: https://github.com/aiven/inkless/pull/843
[#835]: https://github.com/aiven/inkless/pull/835
[#833]: https://github.com/aiven/inkless/pull/833
[#829]: https://github.com/aiven/inkless/pull/829
[#852]: https://github.com/aiven/inkless/pull/852
[#849]: https://github.com/aiven/inkless/pull/849
[#847]: https://github.com/aiven/inkless/pull/847
[#845]: https://github.com/aiven/inkless/pull/845
[#844]: https://github.com/aiven/inkless/pull/844
[#846]: https://github.com/aiven/inkless/pull/846
[#839]: https://github.com/aiven/inkless/pull/839
[#836]: https://github.com/aiven/inkless/pull/836
[#838]: https://github.com/aiven/inkless/pull/838
[#832]: https://github.com/aiven/inkless/pull/832
[#823]: https://github.com/aiven/inkless/pull/823
[#854]: https://github.com/aiven/inkless/pull/854
[#850]: https://github.com/aiven/inkless/pull/850
[#837]: https://github.com/aiven/inkless/pull/837
[#831]: https://github.com/aiven/inkless/pull/831
[#842]: https://github.com/aiven/inkless/pull/842
[#834]: https://github.com/aiven/inkless/pull/834
[#830]: https://github.com/aiven/inkless/pull/830
[`metrics.rst`]: metrics.rst
[`V31__Bound_prune_batches.sql`]: ../../storage/inkless/src/main/resources/db/migration/V31__Bound_prune_batches.sql
[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[inkless-4.2]: https://github.com/aiven/inkless/tree/inkless-4.2
[inkless-release-0.51]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.51
[inkless-4.1.2-0.51]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.51
[inkless-4.2.2-0.51]: https://github.com/aiven/inkless/tree/inkless-4.2.2-0.51
[inkless-4.3.1-0.51]: https://github.com/aiven/inkless/tree/inkless-4.3.1-0.51

---

## [0.50][inkless-release-0.50] (Kafka [4.1.2][inkless-4.1.2-0.50], [4.2.2][inkless-4.2.2-0.50], [4.3.1][inkless-4.3.1-0.50])

### Features
- (inkless:controller) add the SetClassicPrefixInRemoteStorage RPC [KC-582] ([#827])
- (inkless:metadata) add classicPrefixInRemoteStorage flag [KC-580] ([#824])
- (inkless:control_plane) let operators change the control plane connection at runtime ([#759])
- (inkless:metrics) add inkless-tag and kafka-version to app-info ([#821])
- (inkless:ai) support Cursor in the Vale gate hook ([#817])

### Fixes
- (inkless:control-plane) drop the batches timestamp index before release ([#828])
- (inkless:config) require consolidation for the classic-to-diskless switch ([#822])
- (inkless:consume) stop a slow ListOffsets from hanging the broker [KC-537] ([#798])
- (inkless:consolidation) exclude consolidation from ConsumerLag [KC-546] ([#816])
- (inkless:test) raise S3 timeouts and avoid the isolated broker in switch systests ([#813])
- (inkless:build) enable Zip64 for the JMH shadow jar ([#810])
- (inkless:test) replace removed minio images with pgsty fork ([#811])

### Tests
- (inkless) pin ListOffsets answers on born-diskless topics before consolidation [KC-537] ([#820])

### Docs
- (inkless) list only maintained branches in RELEASES ([#819])
- (inkless:release) add 0.49 changelog entry ([#818])

### Chores
- (inkless:ai) instruct agents to use Assisted-by AI attribution ([#815])
- (inkless) introduce vale for linting AI-generated prose ([#807])

### Other
- (inkless:control-plane) rewrite the timestamp lookups of list_offsets_v1 ([#799])
- (inkless) add workflow for linting AI-attributed prose ([#814])

### Config & metric changes
- config added: `inkless.fetch.offset.thread.pool.size` (default 8). It sets the pool that resolves ListOffsets requests. The queue holds 100 requests per thread. A request that finds the queue full fails with a retriable `REQUEST_TIMED_OUT` ([#798]).
- config added: `inkless.control.plane.migration.timeout.ms` (default 300000). It bounds schema migration waits on the database, separately from `socket.timeout.ms` ([#759]).
- config changed: `diskless.allow.from.classic.enable=true` now requires `diskless.remote.storage.consolidation.enable=true`. A node with the switch on and consolidation off fails at startup. Consolidation without the switch is still valid ([#822]).
- config changed: the connection strings of the control plane are broker configs that operators can change at runtime. Setting one to an empty value takes the control plane out of service. Diskless calls then fail fast with a retriable error ([#759]).
- metric mbean added: `io.aiven.inkless.control_plane:type=ControlPlaneAvailability,reason="{reason}"`, attribute `ControlPlaneGatedCallRate` ([#759])
- metric mbean added: `io.aiven.inkless.control_plane:type=ControlPlaneAvailability,state="{state}",reason="{reason}"`, attribute `ControlPlaneAvailability` ([#759])
- metric attr added: `io.aiven.inkless.consume:type=InklessFetchOffsetMetrics :: FetchOffsetRejectedRate` ([#798])
- metric attr added: app-info `inkless-tag` and `kafka-version` next to `version` and `commit-id` ([#821]). `kafka-version` is the Kafka version without the `-inkless` qualifier. On [inkless-4.1], the broker registers the metrics without the `client-id` tagged duplicates, because Kafka 4.1 doesn't tag app-info metrics with the client ID.
- behavior changed: the consolidation fetcher no longer registers `FetcherLagMetrics.ConsumerLag`. `MaxLag` and `ConsolidationLocalLag` still report. Dashboards that sum `ConsumerLag` no longer count consolidation backlog as replica lag ([#816]).

### Postgres schema changes
- [`V30__List_offsets_min_offset_lookup.sql`]: `CREATE OR REPLACE FUNCTION batch_timestamp` and `list_offsets_v1`. Both statements only replace function bodies. The migration takes no table lock and doesn't need a `CONCURRENTLY` step. The new lookup is `MIN(base_offset)` over the timestamp predicate, followed by a point lookup through `batches_by_last_offset_covering_idx`. Its cost follows the partition and not the table. [#799] first added an index on `batches`. [#828] removed it before release, so no released version has that index ([#799], [#828]).

### Upgrade notes
- `SetClassicPrefixInRemoteStorage` is a new controller RPC. No broker sends it in this release ([#827]).
- The `PartitionRecord` and `PartitionChangeRecord` tag 103 is written only when the flag is true, so a cluster that never sets it writes the same records as before ([#824]).
- Set `diskless.remote.storage.consolidation.enable=true` on every node that sets `diskless.allow.from.classic.enable=true` before the upgrade. The check runs per node and does not cover a controller and a broker that disagree ([#822]).
- [inkless-4.1] stays in this release. Aiven supports Kafka 4.1 until 2027-01-27. The 4.1 port of [#759] and [#827] uses the Scala `DynamicBrokerConfig`, `KRaftMetadataCache` and `RequestConvertToJson`, and the behavior matches 4.2 and 4.3. The 4.1 test for ListOffsets on born-diskless topics doesn't cover `OffsetSpec.earliestPendingUpload`, which Kafka 4.1 doesn't have. Local builds of 4.1 need a JDK below 25.

[#827]: https://github.com/aiven/inkless/pull/827
[#824]: https://github.com/aiven/inkless/pull/824
[#759]: https://github.com/aiven/inkless/pull/759
[#821]: https://github.com/aiven/inkless/pull/821
[#817]: https://github.com/aiven/inkless/pull/817
[#828]: https://github.com/aiven/inkless/pull/828
[#822]: https://github.com/aiven/inkless/pull/822
[#798]: https://github.com/aiven/inkless/pull/798
[#816]: https://github.com/aiven/inkless/pull/816
[#813]: https://github.com/aiven/inkless/pull/813
[#810]: https://github.com/aiven/inkless/pull/810
[#811]: https://github.com/aiven/inkless/pull/811
[#820]: https://github.com/aiven/inkless/pull/820
[#819]: https://github.com/aiven/inkless/pull/819
[#818]: https://github.com/aiven/inkless/pull/818
[#815]: https://github.com/aiven/inkless/pull/815
[#807]: https://github.com/aiven/inkless/pull/807
[#799]: https://github.com/aiven/inkless/pull/799
[#814]: https://github.com/aiven/inkless/pull/814
[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[`V30__List_offsets_min_offset_lookup.sql`]: ../../storage/inkless/src/main/resources/db/migration/V30__List_offsets_min_offset_lookup.sql
[inkless-release-0.50]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.50
[inkless-4.1.2-0.50]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.50
[inkless-4.2.2-0.50]: https://github.com/aiven/inkless/tree/inkless-4.2.2-0.50
[inkless-4.3.1-0.50]: https://github.com/aiven/inkless/tree/inkless-4.3.1-0.50

---

## [0.49][inkless-release-0.49] (Kafka [4.1.2][inkless-4.1.2-0.49], [4.2.1][inkless-4.2.1-0.49], [4.3.1][inkless-4.3.1-0.49])

### Fixes
- (inkless:config) allow routine alters on diskless topics with remote.storage.enable=false ([#804])
- (inkless:consolidation) freeze cross-tier start during prune ([#806])
- (inkless:retention) reject new consolidating topics with `remote.log.copy.disable=true` [KC-552] ([#809])
- (inkless:retention) skip consolidating topics in WAL retention [KC-552] ([#808])
- (inkless:controller) count diskless topics with remote storage effectively off [KC-540] ([#805])
- (inkless:consolidation) start consolidation when remote storage is enabled later [KC-540] ([#802])

### Docs
- (inkless) describe TS unification benefits ([#803])
- (inkless) document PostgreSQL planning pressure ([#801])
- (inkless) drop cleanup.policy=delete from the unsupported list ([#800])
- (inkless:release) changelog and cherrypick session for 0.48 ([#797])

### Other
- (inkless:release) move the release workflows to Node 24 action majors ([#796])

### Config & metric changes
- no config or metric changes

### Postgres schema changes
- [`V29__Bootstrap_cross_tier_start_on_prune.sql`]: `CREATE OR REPLACE FUNCTION prune_batches_below_highest_tiered_offset_v1`, which only replaces the function body. The function sets `logs.remote_log_start_offset` to the pre-prune `log_start_offset` when it is null, before pruning advances it ([#806]).

[#804]: https://github.com/aiven/inkless/pull/804
[#806]: https://github.com/aiven/inkless/pull/806
[#809]: https://github.com/aiven/inkless/pull/809
[#808]: https://github.com/aiven/inkless/pull/808
[#805]: https://github.com/aiven/inkless/pull/805
[#802]: https://github.com/aiven/inkless/pull/802
[#803]: https://github.com/aiven/inkless/pull/803
[#801]: https://github.com/aiven/inkless/pull/801
[#800]: https://github.com/aiven/inkless/pull/800
[#797]: https://github.com/aiven/inkless/pull/797
[#796]: https://github.com/aiven/inkless/pull/796
[`V29__Bootstrap_cross_tier_start_on_prune.sql`]: ../../storage/inkless/src/main/resources/db/migration/V29__Bootstrap_cross_tier_start_on_prune.sql
[inkless-release-0.49]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.49
[inkless-4.1.2-0.49]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.49
[inkless-4.2.1-0.49]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.49
[inkless-4.3.1-0.49]: https://github.com/aiven/inkless/tree/inkless-4.3.1-0.49

---

## [0.48][inkless-release-0.48] (Kafka [4.1.2][inkless-4.1.2-0.48], [4.2.1][inkless-4.2.1-0.48], [4.3.1][inkless-4.3.1-0.48])

> Upstream sync: main development base moved to Kafka 4.3.0-SNAPSHOT (from 4.2.0-SNAPSHOT), Scala 2.13.17 -> 2.13.18. [inkless-4.3] (Kafka 4.3.1) has its first release in this increment.

### Features
- (inkless:storage) default S3 API call timeouts to 2s and 1s ([#791])
- (inkless:consume) measure the fetch data phase and its queueing [KC-446] ([#784])
- (inkless:storage) bound and shorten the GCS upload path ([#783])
- (inkless:delete) soft-delete diskless topics and purge in the background [KC-349] ([#782])
- (inkless:consume) default the lagging request-rate limit off, cap batches per partition ([#769])
- (inkless:control-plane) enable batch coalescing by default ([#766])

### Fixes
- (inkless:storage) count retried GCS error responses ([#789])
- (inkless:ci) copy integrationTest JUnit XML into build/junit-xml ([#793])
- (inkless:delete) do not sleep inside the topic purger tick [KC-349] ([#792])
- (inkless:release) exclude sync-tooling commits from the branch-consistency gate ([#794])
- (inkless:ci) update Inkless CI workflow and JUnit catalog parsing ([#788])
- (inkless:gcs) narrow fetch length before opening the reader ([#781])
- (inkless:storage) report an oversized fetch as a storage failure [KC-481] ([#778])
- (inkless:consume) size fetch buffers to the payload [KC-481] ([#772])
- (inkless:consume) serve consumer reads from a lagging AZ replica [KC-461] ([#774])
- (inkless:gcs) count batch object deletions in metrics [KC-483] ([#775])
- (inkless-sync) use trunk merge base for --before-version ([#770])
- (inkless-sync) avoid arithmetic error in conflict count check ([#768])
- (inkless:control_plane) make the diskless fetch budget fair across partitions [KC-407] ([#750])
- (inkless:fetch) preserve legacy fetch request partition identity in response [KC-353] ([#762])
- (inkless:metadata) accept pipe as a client.id AZ separator ([#767])
- (inkless:build) stop reusing `inklessTag` as both the override key and the resolved value [KC-384] ([#765])

### Refactors
- (inkless:consume) drop four never-recorded fetch metrics ([#787])

### Tests
- (inkless:consolidation) tolerate re-delivery in the consume check ([#785])

### Docs
- (inkless:sync) align sync guides with PEP 440 version-consistency fixes ([#780])
- (inkless:consolidation) Diskless Consolidation documentation ([#702])
- (inkless:sync) add sync PR merge steps to main-sync plan ([#776])
- (inkless:release) add 0.47 changelog entry ([#764])

### Chores
- (inkless:ci) drop nightly workflow, schedule system tests instead ([#777])

### Other
- (ci) extend inkless system tests timeout to 3 hours ([#773])

### Config & metric changes
- config added: `inkless.topic.purger.interval.ms`, default 60000 (1 minute); `inkless.topic.purger.max.batches.per.cycle`, default 20000 -- pace the background purge of soft-deleted diskless logs, per broker ([#782])
- config added: `inkless.storage.gcs.connect.timeout`, default 2000; `inkless.storage.gcs.read.timeout`, default 1000 -- bound each GCS request attempt; previously only the google-cloud client defaults (20s/20s) applied ([#783])
- config default changed: `inkless.storage.s3.api.call.timeout` null -> 2000; `inkless.storage.s3.api.call.attempt.timeout` null -> 1000 -- hung S3 calls fail fast instead of relying on the AWS SDK's unbounded defaults ([#791])
- config default changed: `inkless.fetch.lagging.consumer.request.rate.limit` 200 -> 0 (off); `inkless.fetch.find.batches.max.per.partition` 0 -> 1024 -- the lagging consumer thread pool governs GET rate, and the consumer's `fetch.max.bytes` drives per-fetch fan-out ([#769])
- config default changed: `inkless.control.plane.batch.coalescing.enabled` false -> true; the key now documents under the control-plane section of [`configs.rst`] (the duplicate `InklessConfig` define never fed behavior) ([#766])
- metric mbean added: `io.aiven.inkless.delete:type=TopicPurger` with `TopicPurgerRate`, `TopicPurgerBatchesRate`, `TopicPurgerLogsRate`, `TopicPurgerFilesMarkedRate`, `TopicPurgerErrorRate`, `TopicPurgerCycleSaturatedRate`, `TopicPurgerTotalTime`, `TopicPurgerWorkRemain`, `LastSuccessfulTopicPurgeAgeMs`; `PostgresControlPlane :: PurgeDeletedLogsQueryRate`, `PurgeDeletedLogsQueryTime`, `PurgeDeletedLogsLastSuccessfulQueryAgeMs` ([#782])
- metric attrs added: `InklessFetchMetrics :: FetchQueueTime`, `FetchDataTime`, `FetchLaggingObjectBytes`, `InFlightLaggingObjectBytes`, `InFlightLaggingObjectBytesMax` ([#784])
- metric attrs added: `gcs-client-metrics :: object-upload-rate/total`, `server-errors-rate/total`, `throttling-errors-rate/total`, `other-errors-rate/total` ([#783]); retried error responses count toward the error attrs ([#789])
- metric attrs removed: `InklessFetchMetrics :: CacheHitCount`, `CacheMissCount`, `CacheQueryTime`, `CacheStoreTime` -- nothing ever recorded them, so no live series disappears ([#787])

### Postgres schema changes
- [`V27__Find_batches_request_level_min_one_message.sql`] -- `CREATE OR REPLACE FUNCTION find_batches_v2`, no table lock ([#750]).
- [`V28__Soft_delete_logs.sql`] -- `ALTER TABLE logs ADD COLUMN deleted_at` (nullable, no default: catalog-only) and `CREATE INDEX logs_by_deleted_at_idx` (partial, no `CONCURRENTLY`: Flyway runs each migration in a transaction). Both take `ACCESS EXCLUSIVE` on `logs`, which the produce commit path locks per row, so commits wait for the migration; `logs` holds one row per diskless partition, so the scan is short. Also deletes `producer_state` rows orphaned by the old `delete_topic_v1` (row locks only) and adds `purge_deleted_logs_v1`. The index cannot be pre-built because the column does not exist before the migration ([#782]).

[inkless-4.3]: https://github.com/aiven/inkless/tree/inkless-4.3
[#791]: https://github.com/aiven/inkless/pull/791
[#784]: https://github.com/aiven/inkless/pull/784
[#783]: https://github.com/aiven/inkless/pull/783
[#782]: https://github.com/aiven/inkless/pull/782
[#769]: https://github.com/aiven/inkless/pull/769
[#766]: https://github.com/aiven/inkless/pull/766
[#789]: https://github.com/aiven/inkless/pull/789
[#793]: https://github.com/aiven/inkless/pull/793
[#792]: https://github.com/aiven/inkless/pull/792
[#794]: https://github.com/aiven/inkless/pull/794
[#788]: https://github.com/aiven/inkless/pull/788
[#781]: https://github.com/aiven/inkless/pull/781
[#778]: https://github.com/aiven/inkless/pull/778
[#772]: https://github.com/aiven/inkless/pull/772
[#774]: https://github.com/aiven/inkless/pull/774
[#775]: https://github.com/aiven/inkless/pull/775
[#770]: https://github.com/aiven/inkless/pull/770
[#768]: https://github.com/aiven/inkless/pull/768
[#750]: https://github.com/aiven/inkless/pull/750
[#762]: https://github.com/aiven/inkless/pull/762
[#767]: https://github.com/aiven/inkless/pull/767
[#765]: https://github.com/aiven/inkless/pull/765
[#787]: https://github.com/aiven/inkless/pull/787
[#785]: https://github.com/aiven/inkless/pull/785
[#780]: https://github.com/aiven/inkless/pull/780
[#702]: https://github.com/aiven/inkless/pull/702
[#776]: https://github.com/aiven/inkless/pull/776
[#764]: https://github.com/aiven/inkless/pull/764
[#777]: https://github.com/aiven/inkless/pull/777
[#773]: https://github.com/aiven/inkless/pull/773
[`configs.rst`]: configs.rst
[`V27__Find_batches_request_level_min_one_message.sql`]: ../../storage/inkless/src/main/resources/db/migration/V27__Find_batches_request_level_min_one_message.sql
[`V28__Soft_delete_logs.sql`]: ../../storage/inkless/src/main/resources/db/migration/V28__Soft_delete_logs.sql
[inkless-release-0.48]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.48
[inkless-4.1.2-0.48]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.48
[inkless-4.2.1-0.48]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.48
[inkless-4.3.1-0.48]: https://github.com/aiven/inkless/tree/inkless-4.3.1-0.48

## [0.47][inkless-release-0.47] (Kafka [4.1.2][inkless-4.1.2-0.47], [4.2.1][inkless-4.2.1-0.47])

### Features
- (inkless:metrics) add classic-to-diskless replicas outside ISR gauge ([#763])
- (inkless:retention) shorten the file-cleaner interval to 2 minutes ([#745])
- (inkless:retention) bound the file-cleaner deletion worklist [KC-404] ([#743])
- (inkless:retention) add LastSuccessfulFileCleanupAgeMs ([#746])
- (inkless:control_plane) add pg table auto-vacuum tuning ([#747])
- (inkless:release) add changelog generator and backfill 0.33..0.46 ([#713])
- (inkless:storage) split S3 error metrics by operation ([#716])
- (inkless) enable AZ parsing for generated client IDs ([#699])
- (inkless:metrics) add last-successful-operation age gauges [KC-316] ([#735])

### Fixes
- (inkless:retention) size retention enforcement to keep up with produce ([#744])
- (inkless:test) Adjust date in license ([#761])
- (inkless:storage) bound bulk-delete failure logging [KC-430] ([#742])
- (inkless) repair missing control-plane rows on CreatePartitions retry [KC-420] ([#752])
- (inkless:controller) skip switched partitions in unfence ISR expansion ([#754])
- (inkless:switch) clear under-replicated partitions after classic-to-diskless switch ([#697])
- (inkless) bound error-message size on fetch/commit failure paths ([#741])
- (inkless:storage) drain object-store deletes monotonically under throttling [KC-413] ([#715])
- (inkless:consume) stop counting a fast cache load as a cache hit ([#738])
- (inkless:switch) preserve classic prefix on partition increase during switch [KC-387] ([#737])
- (inkless) refresh cached topic config for diskless topics with a local log ([#736])
- (inkless:build) resolve the inkless release tag without git ([#734])
- (inkless:retention) Limit the size of AWS delete error messages ([#733])
- (inkless:release) run finalize-release on the workflow_call path ([#729])

### Tests
- (inkless:consolidation) retention.bytes cross-tier reclaim system test [KC-332] ([#708])
- (inkless:consolidation) DeleteRecords across tiers e2e test [KC-332] ([#712])
- (inkless) retry describeTopics in produceAndConsumeWithClientAZ ([#755])
- (inkless:consolidation) adjust tests to address failures ([#728])
- (inkless:consume) de-flake recentDataUsesRecentExecutorWithoutRateLimit ([#732])

### Docs
- (inkless:ai) add writing style rules to AGENTS.md ([#758])

### Chores
- (inkless:ai) replace probabilistic rule loading with context injection ([#753])

### Other
- retry transient postgres errors in control plane jobs ([#721])

### Config & metric changes
- config added: `file.cleaner.max.files.per.cycle`, default 20000 -- bounds files deleted per cleaning cycle per broker ([#743])
- config default changed: `file.cleaner.interval.ms` 300000 -> 120000 (5 minutes -> 2 minutes) ([#745])
- config default changed: `retention.enforcement.interval.ms` 300000 -> 60000 (5 minutes -> 1 minute); `retention.enforcement.max.batches.per.request` 1000 -> 2000 -- raises sustained per-partition retention-deletion capacity to keep up with continuous produce ([#744])
- metric mbean added: `s3-client-metrics,operation="{operation}"` with per-operation error-rate/total attrs (configured-timeout, io, other, server, throttling) ([#716])
- metric attrs added: `PostgresControlPlane :: <Query>LastSuccessfulQueryAgeMs` for all 16 tracked queries, and `FileCommitter :: LastSuccessfulFileCommitAgeMs` ([#735])
- metric attrs added: `FileCleaner :: LastSuccessfulFileCleanupAgeMs` ([#746]), `FileCleaner :: FileCleanerCycleSaturatedRate` ([#743]), `FileCleaner :: FileCleanerFilesFailedRate` ([#715])

### Postgres schema changes
- [`V23__Init_diskless_log_authoritative_seal.sql`] -- `CREATE OR REPLACE FUNCTION`, no table lock.
- [`V24__Table_storage_tuning.sql`] -- `ALTER TABLE ... SET (...)` storage parameters (autovacuum/fillfactor) on `batches`/`files`/`producer_state`; metadata-only, not a rewrite.
- [`V25__File_cleaner_marked_for_deletion_index.sql`] -- `CREATE INDEX` (no `CONCURRENTLY`: Flyway runs each migration in a transaction). Takes `ACCESS EXCLUSIVE` on `files` for a full-table scan, blocking the produce commit path; runs synchronously at broker startup, so the scan adds to startup latency.
- [`V26__Drop_files_by_state_only_deleting_index.sql`] -- `DROP INDEX` with a 5s `lock_timeout`, superseding V25's index. Operators can avoid the upgrade-path cost by running `DROP INDEX CONCURRENTLY IF EXISTS files_by_state_only_deleting_idx;` ahead of the upgrade.

[#763]: https://github.com/aiven/inkless/pull/763
[#745]: https://github.com/aiven/inkless/pull/745
[#743]: https://github.com/aiven/inkless/pull/743
[#746]: https://github.com/aiven/inkless/pull/746
[#747]: https://github.com/aiven/inkless/pull/747
[#713]: https://github.com/aiven/inkless/pull/713
[#716]: https://github.com/aiven/inkless/pull/716
[#699]: https://github.com/aiven/inkless/pull/699
[#735]: https://github.com/aiven/inkless/pull/735
[#744]: https://github.com/aiven/inkless/pull/744
[#761]: https://github.com/aiven/inkless/pull/761
[#742]: https://github.com/aiven/inkless/pull/742
[#752]: https://github.com/aiven/inkless/pull/752
[#754]: https://github.com/aiven/inkless/pull/754
[#697]: https://github.com/aiven/inkless/pull/697
[#741]: https://github.com/aiven/inkless/pull/741
[#715]: https://github.com/aiven/inkless/pull/715
[#738]: https://github.com/aiven/inkless/pull/738
[#737]: https://github.com/aiven/inkless/pull/737
[#736]: https://github.com/aiven/inkless/pull/736
[#734]: https://github.com/aiven/inkless/pull/734
[#733]: https://github.com/aiven/inkless/pull/733
[#729]: https://github.com/aiven/inkless/pull/729
[#708]: https://github.com/aiven/inkless/pull/708
[#712]: https://github.com/aiven/inkless/pull/712
[#755]: https://github.com/aiven/inkless/pull/755
[#728]: https://github.com/aiven/inkless/pull/728
[#732]: https://github.com/aiven/inkless/pull/732
[#758]: https://github.com/aiven/inkless/pull/758
[#753]: https://github.com/aiven/inkless/pull/753
[#721]: https://github.com/aiven/inkless/pull/721
[`V23__Init_diskless_log_authoritative_seal.sql`]: ../../storage/inkless/src/main/resources/db/migration/V23__Init_diskless_log_authoritative_seal.sql
[`V24__Table_storage_tuning.sql`]: ../../storage/inkless/src/main/resources/db/migration/V24__Table_storage_tuning.sql
[`V25__File_cleaner_marked_for_deletion_index.sql`]: ../../storage/inkless/src/main/resources/db/migration/V25__File_cleaner_marked_for_deletion_index.sql
[`V26__Drop_files_by_state_only_deleting_index.sql`]: ../../storage/inkless/src/main/resources/db/migration/V26__Drop_files_by_state_only_deleting_index.sql
[inkless-release-0.47]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.47
[inkless-4.1.2-0.47]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.47
[inkless-4.2.1-0.47]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.47

## [0.46][inkless-release-0.46] (Kafka [4.1.2][inkless-4.1.2-0.46], [4.2.1][inkless-4.2.1-0.46])

### Features
- (inkless) surface inkless tag at startup and in --version output ([#717])
- (inkless:consume) add diskless reader throughput metrics ([#727])
- (inkless:consolidation) separate ConsolidationFetchBytesInPerSec from replication metric ([#723])
- (inkless:consume) meter control-plane fetch errors separately from data-plane ([#726])
- (inkless:consolidation) delayed fetcher to honor minBytes/maxWaitMs ([#685])

### Fixes
- (inkless:ci) green the upstream test suite (diskless test fixes + flaky quarantine) ([#700])
- (inkless:release) unblock the release workflow ([#714])
- (inkless) allow changing RF for diskless managed topics ([#724])
- (inkless:consolidation) reject follower reads below the cross-tier earliest [KC-332] ([#720])
- (inkless:retention) bound retention enforcement boundary scan to O(cap) ([#722])
- (inkless:consolidation) stop over-reclaiming the classic prefix on rebuilt leaders [KC-332] ([#711])
- (inkless:consolidation) route DeleteRecords to the real leader and report cross-tier low watermark [KC-332] ([#710])
- (inkless:consolidation) route ListOffsets(EARLIEST) to the control plane for consolidating topics [KC-332] ([#709])
- (inkless:switch) [KC-234] force-roll boundary segment at seal to enable tiering ([#694])

### Refactors
- (inkless:delete) improve retention-enforcement observability ([#725])

### Config & metric changes
- no config changes
- metric attrs added: `InklessFetchMetrics :: DisklessBytesOutPerSec, StorageBytesInPerSec, StorageLaggingBytesInPerSec, CacheHitBytesPerSec` (diskless reader throughput metrics, [#727])
- metric attrs added: `InklessFetchMetrics :: PartitionControlPlaneErrorRate` (control-plane fetch errors metered separately, [#726])
- metric attrs added: `PostgresControlPlane :: GetCrossTierLogStartQueryRate, GetCrossTierLogStartQueryTime` (cross-tier consolidation, KC-332)
- metric attrs added: `RetentionEnforcer :: RetentionEnforcementScheduleLagMs` (retention observability, [#725])

[#717]: https://github.com/aiven/inkless/pull/717
[#727]: https://github.com/aiven/inkless/pull/727
[#723]: https://github.com/aiven/inkless/pull/723
[#726]: https://github.com/aiven/inkless/pull/726
[#685]: https://github.com/aiven/inkless/pull/685
[#700]: https://github.com/aiven/inkless/pull/700
[#714]: https://github.com/aiven/inkless/pull/714
[#724]: https://github.com/aiven/inkless/pull/724
[#720]: https://github.com/aiven/inkless/pull/720
[#722]: https://github.com/aiven/inkless/pull/722
[#711]: https://github.com/aiven/inkless/pull/711
[#710]: https://github.com/aiven/inkless/pull/710
[#709]: https://github.com/aiven/inkless/pull/709
[#694]: https://github.com/aiven/inkless/pull/694
[#725]: https://github.com/aiven/inkless/pull/725
[inkless-release-0.46]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.46
[inkless-4.1.2-0.46]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.46
[inkless-4.2.1-0.46]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.46

## [0.45][inkless-release-0.45] (Kafka [4.1.2][inkless-4.1.2-0.45], [4.2.1][inkless-4.2.1-0.45])

### Features
- (inkless:consume) coalesce per-batch buffers and isolate corrupt-batch failures [KC-279] ([#706])
- (inkless:retention) track earliest batch timestamp per log ([#704])
- (inkless:switch) implement `repair` tool for diskless switch ([#686])
- (inkless) add INKLESS_OWNERSHIP manifest as single source of truth ([#693])

### Fixes
- (inkless:retention) decouple enforce_retention_v2 from the log lock ([#705])
- (inkless:consume) bound find_batches_v2 scan to the fetch budget (O(result), not O(read-depth)) [KC-327] ([#701])
- (inkless:ci) guard JUnit parsing against killed-test reports ([#696])
- (inkless:ts-unification) allow diskless+remote.storage on creation when allow-switch flag is on ([#691])
- (inkless:ci) fix RequestQuotaTest and make CI test failures visible ([#692])

### Tests
- (inkless) give each broker an exclusive TS fetch chunk cache dir ([#703])
- (inkless) extract shared TopicConfigTestUtils from duplicated test helpers ([#698])
- (inkless) move diskless controller tests to InklessTest ([#695])
- (inkless:consolidation) [KC-298] add cross-tier retention reclaim system test ([#681])

### Chores
- (inkless:ai) introduce vendor-neutral AI guardrails ([#689])
- (inkless:tools) Update cherry-pick guide, CI workflows, and release documentation ([#690])

### Config & metric changes
- no config changes
- metric attrs added: `InklessFetchMetrics :: FetchResponseSize, PartitionCorruptRecordRate, PartitionPartialFetchRate, PartitionStorageErrorRate` (corrupt-batch isolation, [#706])
- metric attrs added: `PostgresControlPlane :: RepairDisklessLogQueryRate, RepairDisklessLogQueryTime` (repair tool, [#686])

[#706]: https://github.com/aiven/inkless/pull/706
[#704]: https://github.com/aiven/inkless/pull/704
[#686]: https://github.com/aiven/inkless/pull/686
[#693]: https://github.com/aiven/inkless/pull/693
[#705]: https://github.com/aiven/inkless/pull/705
[#701]: https://github.com/aiven/inkless/pull/701
[#696]: https://github.com/aiven/inkless/pull/696
[#691]: https://github.com/aiven/inkless/pull/691
[#692]: https://github.com/aiven/inkless/pull/692
[#703]: https://github.com/aiven/inkless/pull/703
[#698]: https://github.com/aiven/inkless/pull/698
[#695]: https://github.com/aiven/inkless/pull/695
[#681]: https://github.com/aiven/inkless/pull/681
[#689]: https://github.com/aiven/inkless/pull/689
[#690]: https://github.com/aiven/inkless/pull/690
[inkless-release-0.45]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.45
[inkless-4.1.2-0.45]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.45
[inkless-4.2.1-0.45]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.45

## [0.44][inkless-release-0.44] (Kafka [4.1.2][inkless-4.1.2-0.44], [4.2.1][inkless-4.2.1-0.44])

### Features
- (inkless:switch) auto-enable remote.storage atomically on diskless switch ([#678])
- (inkless:consolidation) [KC-298] add JMX metrics for the cross-tier log start offset ([#682])
- (inkless) [KC-298] track and serve the cross-tier earliest offset for consolidated topics ([#670])
- (inkless:switch) implement AlterDisklessSwitch and tooling [KC-97] ([#665])
- (inkless) resolve client AZ from listener map in metadata transformer ([#684])
- (inkless) add inkless.client.az.listener.map config ([#683])
- (inkless:consolidation) route consolidation fetcher through coldpath to avoid cache pollution [KC-171] ([#679])
- (inkless) coalesce contiguous batches into one row in commit_file_v2 ([#671])
- (inkless) add partition fan-in commit metrics ([#675])

### Fixes
- (inkless:consolidation) serve cross-tier earliest offset promptly after startup ([#688])
- (inkless) find_batches rejects offset below log start offset ([#666])
- (inkless:consolidation) don't fence a consolidating leader below the seal ([#677])
- (inkless:controller) fix leader skew for managed diskless after rolling restart ([#643])
- (inkless:consolidation) recover a switched consolidated leader after local-log loss ([#673])

### Tests
- (inkless:consolidation) add dependency-outage system test for consolidation pipeline ([#669])
- (inkless:consolidation) add read-from-remote system tests, harness support ([#654])
- (inkless:consolidation) add born-consolidated pipeline + WAL-prune system test ([#674])

### Docs
- (inkless) document the interceptors introduced for CREATE_TOPIC ([#680])

### Config & metric changes
- config added: `inkless.client.az.listener.map`
- config added: `inkless.consume.cross.tier.log.start.cache.enabled`
- config added: `inkless.consume.cross.tier.log.start.cache.ttl.ms`
- config added: `inkless.control.plane.batch.coalescing.enabled`
- config added: `inkless.cross.tier.log.start.report.interval.ms`
- metric mbean added: `io.aiven.inkless.cache:type=CrossTierLogStartCache`
- metric mbean added: `io.aiven.inkless.delete:type=CrossTierLogStartReporter`
- metric attrs added: `CrossTierLogStartCache :: CacheHits, CacheMisses, CacheSize`
- metric attrs added: `CrossTierLogStartReporter :: PartitionsReported, PendingPartitions, ReportErrors`
- metric attrs added: `PostgresControlPlane :: AdvanceCrossTierLogStartQueryRate, AdvanceCrossTierLogStartQueryTime`
- metric attrs added: `FileCommitter :: BatchesPerPartitionPerCommit, PartitionsPerCommit`

[#678]: https://github.com/aiven/inkless/pull/678
[#682]: https://github.com/aiven/inkless/pull/682
[#670]: https://github.com/aiven/inkless/pull/670
[#665]: https://github.com/aiven/inkless/pull/665
[#684]: https://github.com/aiven/inkless/pull/684
[#683]: https://github.com/aiven/inkless/pull/683
[#679]: https://github.com/aiven/inkless/pull/679
[#671]: https://github.com/aiven/inkless/pull/671
[#675]: https://github.com/aiven/inkless/pull/675
[#688]: https://github.com/aiven/inkless/pull/688
[#666]: https://github.com/aiven/inkless/pull/666
[#677]: https://github.com/aiven/inkless/pull/677
[#643]: https://github.com/aiven/inkless/pull/643
[#673]: https://github.com/aiven/inkless/pull/673
[#669]: https://github.com/aiven/inkless/pull/669
[#654]: https://github.com/aiven/inkless/pull/654
[#674]: https://github.com/aiven/inkless/pull/674
[#680]: https://github.com/aiven/inkless/pull/680
[inkless-release-0.44]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.44
[inkless-4.1.2-0.44]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.44
[inkless-4.2.1-0.44]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.44

## [0.43][inkless-release-0.43] (Kafka [4.1.2][inkless-4.1.2-0.43], [4.2.1][inkless-4.2.1-0.43])

### Fixes
- (inkless:consolidation) start consolidation when remote storage is enabled on a diskless topic ([#672])
- (inkless:consolidation) complete the classic-to-consolidated switch by always sealing and registering ([#651])
- (inkless) Add PostgreSQL socket timeouts for Inkless control plane ([#668])
- (inkless:metrics) exclude consolidating partitions from URP metrics ([#640])
- (inkless) truncate above the seal only if those messages are not consolidated ([#667])

### Config & metric changes
- config added: `inkless.control.plane.connection.pool.timeout.ms`
- config added: `inkless.control.plane.read.connection.pool.timeout.ms`
- config added: `inkless.control.plane.read.socket.timeout.ms`
- config added: `inkless.control.plane.read.tcp.connect.timeout.ms`
- config added: `inkless.control.plane.socket.timeout.ms`
- config added: `inkless.control.plane.tcp.connect.timeout.ms`
- config added: `inkless.control.plane.write.connection.pool.timeout.ms`
- config added: `inkless.control.plane.write.socket.timeout.ms`
- config added: `inkless.control.plane.write.tcp.connect.timeout.ms`

[#672]: https://github.com/aiven/inkless/pull/672
[#651]: https://github.com/aiven/inkless/pull/651
[#668]: https://github.com/aiven/inkless/pull/668
[#640]: https://github.com/aiven/inkless/pull/640
[#667]: https://github.com/aiven/inkless/pull/667
[inkless-release-0.43]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.43
[inkless-4.1.2-0.43]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.43
[inkless-4.2.1-0.43]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.43

## [0.42][inkless-release-0.42] (Kafka [4.1.2][inkless-4.1.2-0.42], [4.2.1][inkless-4.2.1-0.42])

### Features
- (inkless:tools) add operator tooling for topic type switch [KC-97] ([#661])
- (inkless:consolidation) supplement local log with diskless data on fetch [KC-168] ([#638])
- (inkless:consolidation) serve consolidated reads from remote via OFFSET_MOVED_TO_TIERED_STORAGE ([#650])
- (inkless) ensure unclean leader election is disabled on classic-to-diskless switch [KC-129] ([#647])
- (inkless) KC-156 diskless leader epoch for consolidation truncation ([#631])
- (inkless) add controller guards for classic-to-diskless switch [POD-2464] ([#634])
- (inkless:test) implement system tests for classic to diskless switch ([#581])
- (inkless:consolidation) make fetch quota config dynamic ([#637])
- (inkless) add dedicated rate limit for consolidation fetch [KC-145] ([#636])
- (inkless:consolidation) add separate wiring for consolidation fetcher [KC-160] ([#635])

### Fixes
- (inkless:switch) Fix stale HW on switched leader promotion ([#660])
- (inkless:systest) fix sigstop and slow consumer giving false negatives ([#659])
- (inkless) create tiered topic when diskless.enable=false and system is disabled ([#641])
- (inkless) reject topic creation with config conflicting with diskless regex ([#642])
- (inkless) Remove consolidating fetchers unconditionally ([#629])

### Refactors
- (inkless) clarify fetch routing for consolidating partitions ([#633])

### Tests
- (inkless:systest) run ducktape system tests against consolidated topics ([#645])
- (inkless) Integration test for diskless + consolidate separately ([#639])

### Docs
- (inkless) Enrich documentation of classicToDisklessStartOffset ([#658])
- (inkless) fix rendering of release sync prompt ([#648])
- (inkless:switch) Document classic to diskless switch ([#632])

### Config & metric changes
- no config changes

[#661]: https://github.com/aiven/inkless/pull/661
[#638]: https://github.com/aiven/inkless/pull/638
[#650]: https://github.com/aiven/inkless/pull/650
[#647]: https://github.com/aiven/inkless/pull/647
[#631]: https://github.com/aiven/inkless/pull/631
[#634]: https://github.com/aiven/inkless/pull/634
[#581]: https://github.com/aiven/inkless/pull/581
[#637]: https://github.com/aiven/inkless/pull/637
[#636]: https://github.com/aiven/inkless/pull/636
[#635]: https://github.com/aiven/inkless/pull/635
[#660]: https://github.com/aiven/inkless/pull/660
[#659]: https://github.com/aiven/inkless/pull/659
[#641]: https://github.com/aiven/inkless/pull/641
[#642]: https://github.com/aiven/inkless/pull/642
[#629]: https://github.com/aiven/inkless/pull/629
[#633]: https://github.com/aiven/inkless/pull/633
[#645]: https://github.com/aiven/inkless/pull/645
[#639]: https://github.com/aiven/inkless/pull/639
[#658]: https://github.com/aiven/inkless/pull/658
[#648]: https://github.com/aiven/inkless/pull/648
[#632]: https://github.com/aiven/inkless/pull/632
[inkless-release-0.42]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.42
[inkless-4.1.2-0.42]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.42
[inkless-4.2.1-0.42]: https://github.com/aiven/inkless/tree/inkless-4.2.1-0.42

## [0.41][inkless-release-0.41] (Kafka [4.1.2][inkless-4.1.2-0.41], [4.2.0][inkless-4.2.0-0.41])

### Features
- (inkless) KC-72 Reconcile stale records after diskless switch ([#612])
- (inkless:consume) Add request hedging for storage reads ([#582])

### Fixes
- (inkless) initialize diskless switch for legacy alter configs ([#630])
- (inkless:consolidation) prevent ConsolidationFetcherThread crash on topic deletion ([#627])
- (inkless:switch) bump leader epoch on classic-to-diskless switch ([#626])
- (inkless:build) pass commitId to Gradle for worktree builds ([#628])
- (inkless) retry describeTopics in InklessManagedReplicasClusterTest for metadata propagation ([#625])
- (inkless) ensure ReplicaManager shutdown in Inkless tests ([#623])

### Refactors
- (inkless) SharedState to own StorageBackend lifecycle ([#562])
- (inkless) extract Inkless tests from ReplicaManagerTest into standalone file ([#624])

### Tests
- (inkless:switch) add consolidated diskless integration tests with transition matrix ([#617])

### Docs
- (inkless) add system test documentation ([#588])

### Config & metric changes
- config added: `inkless.fetch.hedge.total.time.threshold.ms`
- config added: `inkless.fetch.hedge.ttfb.threshold.ms`
- metric attrs added: `InklessFetchMetrics :: HedgeRequestRate, HedgeWonRate, HedgeTtfbTriggeredRate, HedgeTotalTimeTriggeredRate` (request hedging, [#582])

[#612]: https://github.com/aiven/inkless/pull/612
[#582]: https://github.com/aiven/inkless/pull/582
[#630]: https://github.com/aiven/inkless/pull/630
[#627]: https://github.com/aiven/inkless/pull/627
[#626]: https://github.com/aiven/inkless/pull/626
[#628]: https://github.com/aiven/inkless/pull/628
[#625]: https://github.com/aiven/inkless/pull/625
[#623]: https://github.com/aiven/inkless/pull/623
[#562]: https://github.com/aiven/inkless/pull/562
[#624]: https://github.com/aiven/inkless/pull/624
[#617]: https://github.com/aiven/inkless/pull/617
[#588]: https://github.com/aiven/inkless/pull/588
[inkless-release-0.41]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.41
[inkless-4.1.2-0.41]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.41
[inkless-4.2.0-0.41]: https://github.com/aiven/inkless/tree/inkless-4.2.0-0.41

## [0.40][inkless-release-0.40] (Kafka [4.1.2][inkless-4.1.2-0.40], [4.2.0][inkless-4.2.0-0.40])

### Features
- (inkless) Introduce CREATE_TOPICS config interceptor framework and DisklessForceCreateTopicInterceptor ([#614])
- (inkless:switch) auto-enable remote.storage.enable on diskless topic creation ([#619])
- (inkless:switch) validate diskless requires remote storage when consolidation enabled ([#616])
- (inkless:switch) expose DisklessWithoutRemoteStorageCount metric for legacy topics ([#618])
- (inkless) Support OffsetsForLeaderEpoch for partitions switched to diskless ([#613])
- (inkless) POD-2395 Prune consolidated diskless offsets ([#587])
- (inkless:switch) support DELETE_RECORDS for hybrid partitions ([#611])
- (inkless) POD-2456 Enable offset fetch in consolidating partitions ([#594])
- (inkless) POD-2457 Allow transactional offset commits for Diskless sources ([#596])

### Fixes
- (inkless) add KafkaConfigTest validation for diskless force topic regexes ([#622])
- (inkless) allow searching offsets in UnifiedLog only if switched topics are in sync ([#620])
- (inkless) correctly migrate all producer states after a diskless switch ([#615])
- (inkless:fetch) properly propagate exception back on failing FetchOffset ([#608])
- (inkless:switch) Advance HW past stale checkpoint for sealed leader after restart ([#605])
- (inkless:switch) Init Diskless Log on Control Plane on leader changes ([#603])
- (inkless:migration) reschedule fetcher on leader change during pending migration ([#600])
- (inkless) POD-1965 Use local log start in DisklessLeaderEndPoint ([#591])
- (inkless:migration) catch up replicas that are below the seal ([#598])
- (inkless) Ensure additional system topics created as classic when log.diskless.enable=true [POD-1312] ([#586])

### Refactors
- (inkless:consolidation) rename and improve ConsolidationMetrics ([#621])
- (inkless:switch) drop sealing and registering from BrokerMetadataPublisher ([#604])
- (inkless) Rename diskless migration to diskless switch ([#601])

### Tests
- (inkless:switch) Add invariant tests for sealed partition recovery ([#609])
- (inkless) add test for verifying consolidating partition reassignment ([#599])

### Chores
- (inkless) remove FileMerger component and all related infrastructure ([#607])

### Config & metric changes
- config added: `inkless.consolidation.cleanup.interval.ms`
- config removed: `inkless.control.plane.file.merge.lock.period.ms`
- config removed: `inkless.control.plane.file.merge.size.threshold.bytes`
- config removed: `inkless.control.plane.read.file.merge.lock.period.ms`
- config removed: `inkless.control.plane.read.file.merge.size.threshold.bytes`
- config removed: `inkless.control.plane.write.file.merge.lock.period.ms`
- config removed: `inkless.control.plane.write.file.merge.size.threshold.bytes`
- config removed: `inkless.file.merger.interval.ms`
- config removed: `inkless.file.merger.temp.dir`
- metric mbean removed: `io.aiven.inkless.merge:type=FileMerger` (FileMerger component removed, [#607])
- metric attrs removed: `FileMerger :: FileMergeErrorRate, FileMergeFilesRate, FileMergeRate, FileMergeTotalTime, FileUploadTime` ([#607])
- metric attrs removed: `PostgresControlPlane :: {Commit,Get,Release}FileMergeWorkItemQuery{Rate,Time}` ([#607])

[#614]: https://github.com/aiven/inkless/pull/614
[#619]: https://github.com/aiven/inkless/pull/619
[#616]: https://github.com/aiven/inkless/pull/616
[#618]: https://github.com/aiven/inkless/pull/618
[#613]: https://github.com/aiven/inkless/pull/613
[#587]: https://github.com/aiven/inkless/pull/587
[#611]: https://github.com/aiven/inkless/pull/611
[#594]: https://github.com/aiven/inkless/pull/594
[#596]: https://github.com/aiven/inkless/pull/596
[#622]: https://github.com/aiven/inkless/pull/622
[#620]: https://github.com/aiven/inkless/pull/620
[#615]: https://github.com/aiven/inkless/pull/615
[#608]: https://github.com/aiven/inkless/pull/608
[#605]: https://github.com/aiven/inkless/pull/605
[#603]: https://github.com/aiven/inkless/pull/603
[#600]: https://github.com/aiven/inkless/pull/600
[#591]: https://github.com/aiven/inkless/pull/591
[#598]: https://github.com/aiven/inkless/pull/598
[#586]: https://github.com/aiven/inkless/pull/586
[#621]: https://github.com/aiven/inkless/pull/621
[#604]: https://github.com/aiven/inkless/pull/604
[#601]: https://github.com/aiven/inkless/pull/601
[#609]: https://github.com/aiven/inkless/pull/609
[#599]: https://github.com/aiven/inkless/pull/599
[#607]: https://github.com/aiven/inkless/pull/607
[inkless-release-0.40]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.40
[inkless-4.1.2-0.40]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.40
[inkless-4.2.0-0.40]: https://github.com/aiven/inkless/tree/inkless-4.2.0-0.40

## [0.39][inkless-release-0.39] (Kafka [4.1.2][inkless-4.1.2-0.39])

### Features
- (inkless) fast fail producing during classic-to-diskless migration ([#595])
- (inkless) Always allow fetching from replicas for migrated partitions ([#593])
- (inkless) extended metrics for diskless migration states tracking ([#589])
- (inkless) add metrics for consolidated topic partitions ([#590])

### Config & metric changes
- New metrics for diskless migration state tracking ([#589]) and consolidated
  topic partitions ([#590]).
- Documentation catch-up: [`docs/inkless/metrics.rst`] expanded from 3 to 16 mbeans
  in this release (KC-1, [#592]). Most of the mbeans that appear "new" in the doc
  diff (fetch, produce, delete, cache, control-plane, thread-pool, AZ-awareness)
  were already shipping earlier; they became documented here. Do not read the
  raw metrics diff for this release as newly introduced metrics.

[#595]: https://github.com/aiven/inkless/pull/595
[#593]: https://github.com/aiven/inkless/pull/593
[#589]: https://github.com/aiven/inkless/pull/589
[#590]: https://github.com/aiven/inkless/pull/590
[`docs/inkless/metrics.rst`]: metrics.rst
[#592]: https://github.com/aiven/inkless/pull/592
[inkless-release-0.39]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.39
[inkless-4.1.2-0.39]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.39

## [0.38][inkless-release-0.38] (Kafka [4.1.2][inkless-4.1.2-0.38])

### Features
- (inkless) Support ListOffsets for all cases of diskless partitions ([#584])
- (inkless) POD-2394 Implement read path for consolidated logs ([#583])
- (inkless) Support basic ListOffset for hybrid topics ([#577])
- (inkless) POD-2398 Integration test for consolidation produce path ([#569])
- (inkless) POD-2393 Add DisklessLeaderEndPoint to handle fetch requests ([#568])
- (inkless) Set migrating partitions in KRaft metadata ([#580])
- (inkless) Abort transactions on partition sealing ([#573])
- (inkless) POD-2392 Implement consolidating partition tracking ([#567])
- (inkless:consume) Add time-to-first-byte (TTFB) metric for storage reads ([#575])
- (inkless) Init diskless log on Control Plane ([#563])
- (inkless) Add TS Consolidation configs ([#556])
- (inkless:config) enforce diskless feature flag dependency chain ([#560])
- (inkless:docker) add diskless tiered storage unification demo ([#559])
- (inkless) allow reading from UnifiedLog for diskless topics ([#553])
- (inkless:metadata) Remove topic already diskless from InitDisklessLog Controller API ([#547])
- (inkless) Orchestrate classic-to-diskless migration ([#536])
- (inkless) Parse request and response of InitDisklessLog ([#545])
- (inkless:config) Enforce diskless.allow.from.classic.enable ([#546])

### Fixes
- (inkless) Stop replicating after migration to diskless is completed ([#585])
- (cache) respect max-idle=-1 (disable idle eviction) ([#470])
- (inkless) Create Partition object even when diskless is enabled ([#574])
- (inkless:migration) Avoid deadlock in InitDisklessLogBatchQueue ([#578])
- (inkless) Add InitDisklessLog JSON conversion to RequestConvertToJson ([#570])
- (inkless:migration) Fix InitDisklessLogManager gaps during partition registration ([#566])
- (inkless:migration) fix classic-to-diskless migration validation and add LogConfigTest to CI ([#558])
- (inkless:migration) bypass diskless/remote-storage mutual exclusion for classic-to-diskless migration ([#555])
- (inkless:consume) handle error path in lastOffsetForLeaderEpoch for diskless topics ([#554])
- (inkless:metrics) Fix double-counting of diskless topic and partition metrics ([#552])

### Refactors
- (inkless) Rename disklessStartOffset to classicToDisklessStartOffset ([#572])
- (inkless) Split InitDisklessLogManager logic into separate components ([#561])
- (inkless) Refactor InitDisklessLog flow and add integration tests ([#549])

### Other
- Fix potential leak when closing resources ([#565])
- update Kafka version variables to 4.2.0-inkless-SNAPSHOT ([#548])

### Config & metric changes
- config added: `inkless.consolidation.*` (TS Consolidation configs, [#556])
- `diskless.allow.from.classic.enable` feature flag enforced ([#546], [#560]).

[#584]: https://github.com/aiven/inkless/pull/584
[#583]: https://github.com/aiven/inkless/pull/583
[#577]: https://github.com/aiven/inkless/pull/577
[#569]: https://github.com/aiven/inkless/pull/569
[#568]: https://github.com/aiven/inkless/pull/568
[#580]: https://github.com/aiven/inkless/pull/580
[#573]: https://github.com/aiven/inkless/pull/573
[#567]: https://github.com/aiven/inkless/pull/567
[#575]: https://github.com/aiven/inkless/pull/575
[#563]: https://github.com/aiven/inkless/pull/563
[#556]: https://github.com/aiven/inkless/pull/556
[#560]: https://github.com/aiven/inkless/pull/560
[#559]: https://github.com/aiven/inkless/pull/559
[#553]: https://github.com/aiven/inkless/pull/553
[#547]: https://github.com/aiven/inkless/pull/547
[#536]: https://github.com/aiven/inkless/pull/536
[#545]: https://github.com/aiven/inkless/pull/545
[#546]: https://github.com/aiven/inkless/pull/546
[#585]: https://github.com/aiven/inkless/pull/585
[#470]: https://github.com/aiven/inkless/pull/470
[#574]: https://github.com/aiven/inkless/pull/574
[#578]: https://github.com/aiven/inkless/pull/578
[#570]: https://github.com/aiven/inkless/pull/570
[#566]: https://github.com/aiven/inkless/pull/566
[#558]: https://github.com/aiven/inkless/pull/558
[#555]: https://github.com/aiven/inkless/pull/555
[#554]: https://github.com/aiven/inkless/pull/554
[#552]: https://github.com/aiven/inkless/pull/552
[#572]: https://github.com/aiven/inkless/pull/572
[#561]: https://github.com/aiven/inkless/pull/561
[#549]: https://github.com/aiven/inkless/pull/549
[#565]: https://github.com/aiven/inkless/pull/565
[#548]: https://github.com/aiven/inkless/pull/548
[inkless-release-0.38]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.38
[inkless-4.1.2-0.38]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.38

## [0.37][inkless-release-0.37] (Kafka [4.0.2][inkless-4.0.2-0.37], [4.1.2][inkless-4.1.2-0.37])

### Features
- (inkless) add bytes limit to cache ([#544])
- (inkless) Expose InitDisklessLog controller API ([#541])
- (controller:diskless) add partitions support for diskless topics ([#540])
- (controller:diskless) enable immediate partition reassignment ([#537])
- (storage:inkless) add control plane method for getting the producer states ([#530])
- (inkless) Add metrics for sealed partitions ([#534])
- (inkless:sync) add upstream sync tooling and documentation ([#498])
- (diskless) add managed replicas routing to metadata transformer ([#504])
- (inkless) Seal the local log when a topic is migrated from classic to diskless ([#533])
- (inkless) implement InitDisklessLog Controller API ([#531])
- (metadata:diskless) add controller metrics for diskless topics ([#503])
- (metadata:diskless) implement managed replicas for diskless topics ([#492])
- (storage:inkless) InitDisklessLog Diskless Controller API ([#528])
- (produce) optimize AppendCompleter to complete futures first ([#529])

### Refactors
- (inkless:consume) replace ByteRange.coalesce with BoundingRangeAlignment strategy ([#532])
- (inkless) improve thread pool lifecycle management ([#475])
- (metadata:diskless) preserve leader epoch in metadata transformer ([#539])
- (inkless) cache LogConfig in InklessMetadataView ([#474])

### Tests
- (metadata:diskless) add integration tests for managed replicas ([#542])

### Docs
- (inkless) add managed replicas documentation ([#535])
- (docker:inkless) add managed replicas demo with test procedure ([#543])

### Config & metric changes
- config added: `inkless.consume.cache.max.bytes`

[#544]: https://github.com/aiven/inkless/pull/544
[#541]: https://github.com/aiven/inkless/pull/541
[#540]: https://github.com/aiven/inkless/pull/540
[#537]: https://github.com/aiven/inkless/pull/537
[#530]: https://github.com/aiven/inkless/pull/530
[#534]: https://github.com/aiven/inkless/pull/534
[#498]: https://github.com/aiven/inkless/pull/498
[#504]: https://github.com/aiven/inkless/pull/504
[#533]: https://github.com/aiven/inkless/pull/533
[#531]: https://github.com/aiven/inkless/pull/531
[#503]: https://github.com/aiven/inkless/pull/503
[#492]: https://github.com/aiven/inkless/pull/492
[#528]: https://github.com/aiven/inkless/pull/528
[#529]: https://github.com/aiven/inkless/pull/529
[#532]: https://github.com/aiven/inkless/pull/532
[#475]: https://github.com/aiven/inkless/pull/475
[#539]: https://github.com/aiven/inkless/pull/539
[#474]: https://github.com/aiven/inkless/pull/474
[#542]: https://github.com/aiven/inkless/pull/542
[#535]: https://github.com/aiven/inkless/pull/535
[#543]: https://github.com/aiven/inkless/pull/543
[inkless-release-0.37]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.37
[inkless-4.0.2-0.37]: https://github.com/aiven/inkless/tree/inkless-4.0.2-0.37
[inkless-4.1.2-0.37]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.37

## [0.36][inkless-release-0.36] (Kafka [4.0.0][inkless-4.0.0-0.36], [4.0.2][inkless-4.0.2-0.36], [4.1.1][inkless-4.1.1-0.36], [4.1.2][inkless-4.1.2-0.36])

### Features
- (inkless:config) disallow setting diskless.enable if diskless storage system is disabled ([#520])

### Fixes
- (inkless:test) Fix KafkaConfigTest for CLASSIC_REMOTE_STORAGE_FORCE_EXCLUDE_TOPIC_REGEXES_CONFIG ([#521])
- (inkless) Fix error message when diskless.enable and remote.storage.enable are set ([#516])

### Chores
- (build) Set Docker API version 1.44 in Gradle config ([#519])

### Config & metric changes
- no config changes

[#520]: https://github.com/aiven/inkless/pull/520
[#521]: https://github.com/aiven/inkless/pull/521
[#516]: https://github.com/aiven/inkless/pull/516
[#519]: https://github.com/aiven/inkless/pull/519
[inkless-release-0.36]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.36
[inkless-4.0.0-0.36]: https://github.com/aiven/inkless/tree/inkless-4.0.0-0.36
[inkless-4.0.2-0.36]: https://github.com/aiven/inkless/tree/inkless-4.0.2-0.36
[inkless-4.1.1-0.36]: https://github.com/aiven/inkless/tree/inkless-4.1.1-0.36
[inkless-4.1.2-0.36]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.36

## [0.35][inkless-release-0.35] (Kafka [4.0.0][inkless-4.0.0-0.35], [4.1.1][inkless-4.1.1-0.35])

> Upstream sync: main development base moved to Kafka 4.2.0-SNAPSHOT (from 4.1.0-SNAPSHOT), Scala 2.13.16 -> 2.13.17.

### Features
- (metadata) Introduce ClassicTopicRemoteStorageForcePolicy ([#514])
- Disallow setting remote.storage.enable when diskless.enable is set to true ([#511])

### Chores
- (ci) use Docker API version 1.44 ([#509])
- (ci) replace usage of JDK 23 with 25 ([#502])
- (inkless) Update demo and documentation for GHCR images ([#497])
- (inkless:release) add gh workflows to release inkless artifacts ([#489])

### Other
- storage: add metrics constructor to InMemoryStorage ([#510])

### Config & metric changes
- no config changes

[#514]: https://github.com/aiven/inkless/pull/514
[#511]: https://github.com/aiven/inkless/pull/511
[#509]: https://github.com/aiven/inkless/pull/509
[#502]: https://github.com/aiven/inkless/pull/502
[#497]: https://github.com/aiven/inkless/pull/497
[#489]: https://github.com/aiven/inkless/pull/489
[#510]: https://github.com/aiven/inkless/pull/510
[inkless-release-0.35]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.35
[inkless-4.0.0-0.35]: https://github.com/aiven/inkless/tree/inkless-4.0.0-0.35
[inkless-4.1.1-0.35]: https://github.com/aiven/inkless/tree/inkless-4.1.1-0.35

## [0.34][inkless-release-0.34] (Kafka [4.0.0][inkless-4.0.0-0.34], [4.1.1][inkless-4.1.1-0.34])

### Features
- Allow switching diskless.enable from false to true ([#486])

### Fixes
- (storage:metrics) eagerly initialize meters with only topicType tag ([#493])

### Refactors
- (metadata:diskless) fail on topic creation with replica assignment ([#488])

### Docs
- (inkless) update architecture diagram ([#487])
- (inkless) update readme with new sections and glossary ([#483])
- (inkless) fix performance docs ([#482])
- (inkless) fix relation with kips on client-az awareness ([#485])
- (inkless) add az-alignment feature documentation ([#481])

### Chores
- (storage:inkless) add jooq classes ([#490])

### Config & metric changes
- no config changes

[#486]: https://github.com/aiven/inkless/pull/486
[#493]: https://github.com/aiven/inkless/pull/493
[#488]: https://github.com/aiven/inkless/pull/488
[#487]: https://github.com/aiven/inkless/pull/487
[#483]: https://github.com/aiven/inkless/pull/483
[#482]: https://github.com/aiven/inkless/pull/482
[#485]: https://github.com/aiven/inkless/pull/485
[#481]: https://github.com/aiven/inkless/pull/481
[#490]: https://github.com/aiven/inkless/pull/490
[inkless-release-0.34]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.34
[inkless-4.0.0-0.34]: https://github.com/aiven/inkless/tree/inkless-4.0.0-0.34
[inkless-4.1.1-0.34]: https://github.com/aiven/inkless/tree/inkless-4.1.1-0.34

## [0.33][inkless-release-0.33] (Kafka [4.0.0][inkless-4.0.0-0.33], [4.1.1][inkless-4.1.1-0.33])

First release under the global Inkless iteration counter (previously
`inkless-4.0.0-rc32` / `inkless-4.1.1-rc1`; see
[VERSIONING-STRATEGY.md](VERSIONING-STRATEGY.md)).

### Refactors
- (inkless:metrics) only add topic-type tag on all topic stats ([#472])

### Docs
- (inkless) add versioning strategy ([#479])

### Config & metric changes
- no config changes

[#472]: https://github.com/aiven/inkless/pull/472
[#479]: https://github.com/aiven/inkless/pull/479
[inkless-release-0.33]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.33
[inkless-4.0.0-0.33]: https://github.com/aiven/inkless/tree/inkless-4.0.0-0.33
[inkless-4.1.1-0.33]: https://github.com/aiven/inkless/tree/inkless-4.1.1-0.33
