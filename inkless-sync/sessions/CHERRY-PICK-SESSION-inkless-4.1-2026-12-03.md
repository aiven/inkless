# Cherry-pick session: `inkless-4.1`

## Session info
- **Date**: 2026-12-03
- **Source**: origin/main ([124717430b], [#927])
- **Target**: [inkless-4.1]
- **Base**: [inkless-4.1.2-0.52]
- **Branch**: `inkless-4.1-0.53`
- **Status**: complete, for [inkless-release-0.53]

---

## Commits to cherry-pick

The range is [inkless-release-0.52..124717430b] on the first parent of `main`. [#919] changes only [`inkless-sync/main-sync.sh`]. [`branch-consistency.sh`] excludes sync-tooling commits. This session skips [#919].

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [7f5b4b311f] | [#882] | `feat(inkless:switch): elect a chosen replica in phase 1 of the classic-to-diskless switch [KC-717]` | Applied (conflict) |
| 2 | [15c50d5304] | [#889] | `docs(inkless:switch): document how to move local logs past the old seal after lower-seal [KC-837]` | Applied |
| 3 | [2929e6794c] | [#885] | `test(inkless:switch): hold each switch step before injecting faults [KC-838]` | Applied |
| 4 | [b76e2f8459] | [#895] | `test(inkless:control-plane): wait for topic metadata before describing it [KC-855]` | Applied |
| 5 | [37a24af147] | [#894] | `fix(inkless:ci): skip push runs on release-prep branches` | Applied |
| 6 | [92381fb425] | [#896] | `fix(inkless:switch): stamp the diskless leader epoch on consumer fetches of a switched partition [KC-852]` | Applied (conflict) |
| 7 | [241ca2b24b] | [#899] | `fix(inkless:controller): reject a topic type flag that isn't true or false` | Applied |
| 8 | [3e6930df46] | [#901] | `fix(inkless:switch): don't answer a classic epoch from a log that ends below the seal [KC-866]` | Applied |
| 9 | [33baf7690a] | [#904] | `fix(inkless:switch): answer OffsetsForLeaderEpoch on in-sync followers while the switch is pending [KC-870]` | Applied |
| 10 | [72e42cd527] | [#898] | `fix(inkless:metadata): prefer controller leader for managed replicas [KC-869]` | Applied |
| 11 | [55409b00a6] | [#900] | `fix(inkless:switch): return a diskless leader epoch with a diskless offset in ListOffsets [KC-865]` | Applied (conflict) |
| 12 | [b3a0562bea] | [#903] | `fix(inkless:switch): reject DeleteRecords while the switch is pending or in phase 1 [KC-867]` | Applied |
| 13 | [0ab94153e5] | [#907] | `fix(inkless:consolidation): don't supplement an empty local read of a consolidating partition [KC-848]` | Applied (conflict) |
| 14 | [f9fbc1c563] | [#909] | `chore(ci): skip CI Complete and Pull Request Reviewed outside apache/kafka` | Applied |
| 15 | [a37422bef6] | [#887] | `fix(inkless:test): load inkless_produce_consume_test without the Antithesis SDK` | Applied |
| 16 | [3c784a528a] | [#905] | `fix(inkless:switch): rebuild a follower below the seal when the leader's local log starts past it [KC-872]` | Applied (conflict) |
| 17 | [ac46047401] | [#908] | `fix(inkless:switch): skip partitions in phase 1 in the consolidated log pruner [KC-878]` | Applied |
| 18 | [c01b3f94d4] | [#913] | `ci: add Dependabot for the inkless module dependencies` | Applied |
| 19 | [9a4923ffc6] | [#906] | `fix(inkless:control-plane): guard against stale PostgreSQL standby reads [KC-859]` | Applied (conflict) |
| 20 | [149e3e1c7d] | [#915] | `fix(inkless:s3): switch default S3 retry mode to standard and record call-level timeouts [KC-874]` | Applied |
| 21 | [7616ca36ed] | [#918] | `chore(inkless:ci): add a single result job for branch rules` | Applied |
| 22 | [c730503370] | [#922] | `fix(inkless:test): test the inkless tag suffix without the baked version file` | Applied (conflict) |
| 23 | [3115387873] | [#911] | `fix(inkless:consolidation): skip the diskless supplement when the local read ends mid-batch [KC-876]` | Applied |
| 24 | [80fcbadff9] | [#921] | `fix(inkless:test): eliminate KRaft topic metadata propagation races in integration tests` | Applied |
| 25 | [f9ebbbbd4e] | [#910] | `feat(inkless:control-plane): add standby circuit breaker with primary fallback [KC-858]` | Applied |
| 26 | [f59eee6e1a] | [#923] | `ci(inkless): fix Gradle caching, add PR cancellation, and shard tests` | Applied (conflict) |
| 27 | [c8ab585a31] | [#924] | `test(inkless): speed up Postgres test setup and cluster test poll intervals` | Applied (conflict) |
| 28 | [8f7e180196] | [#928] | `fix(inkless:docker): bump the tiered-storage plugin to 1.2.1 in images` | Applied |
| 29 | [84554137b1] | [#916] | `fix(inkless:switch): keep DeleteRecords below the log start from regressing EARLIEST [KC-879]` | Applied |
| 30 | [1f3e0adca0] | [#926] | `ci(inkless): tighten upstream CI triggers and build edge tarball once` | Applied |
| 31 | [5fe376a932] | [#917] | `fix(inkless:test): query topic state from a controller host in switch tests` | Applied |
| 32 | [6969213574] | [#933] | `fix(inkless:ci): limit main cache writers and run validate in parallel with tests` | Applied |
| 33 | [124717430b] | [#927] | `fix(inkless:switch): advance the leader's local log start past the seal on DeleteRecords [KC-880]` | Applied |

---

## Conflict resolution log

### [#882] - elect a chosen replica in phase 1

**File**: `metadata/.../ReplicationControlManager.java`
- **Conflict**: the incoming side adds `electPhaseOneLeader` next to `logPartitionChangeInfo`, which 4.1 doesn't have.
- **Resolution**: added only `electPhaseOneLeader`. The `PartitionChangeBuilder` on 4.1 takes the ELR flag through `setEligibleLeaderReplicasEnabled`, not the constructor.

### [#896] - diskless leader epoch on consumer fetches

**File**: `metadata/.../KRaftMetadataCache.java` (deleted on 4.1)
- **Conflict**: the Java metadata cache doesn't exist on 4.1.
- **Resolution**: dropped the Java file and added the `initialDisklessLeaderEpoch` tagged field to the Scala `kafka.server.metadata.KRaftMetadataCache`, next to `lastClassicLeaderEpoch`.

### [#900] - diskless leader epoch in ListOffsets

**File**: `core/.../ReplicaManagerInklessTest.scala`
- **Conflict**: imports. 4.1 imports `org.apache.kafka.common.record._`, and main splits records into `record.internal`.
- **Resolution**: kept 4.1's record import and added `ApiKeys` to the protocol import.

### [#905] - rebuild a follower below the seal

**File**: `core/.../InklessTopicTypeSwitcherClusterTest.java`
- **Conflict**: 4.1 sizes the follower pool with `REMOTE_LOG_MANAGER_THREAD_POOL_SIZE_PROP`.
- **Resolution**: added `LOG_CLEANUP_INTERVAL_MS_CONFIG` and kept 4.1's thread pool property.

### [#906] - stale PostgreSQL standby reads

**Files**: `core/.../DynamicBrokerConfig.scala`, `core/.../ConsolidationFetcherThreadTest.scala`
- **Conflict**: a comment that names `DynamicBrokerConfig.AllDynamicConfigs` on 4.1, and test imports.
- **Resolution**: kept 4.1's name and took "four names" from the incoming side. Imported `TimestampAndOffset` from `org.apache.kafka.common.record.FileRecords`.

### [#907] - empty local read of a consolidating partition

**Files**: `core/.../DelayedFetchTest.scala`, `core/.../ReplicaManagerInklessTest.scala`
- **Conflict**: imports and `LogReadResult` calls. 4.1 has `LogReadResult` in `org.apache.kafka.server`, and the constructor takes no `Errors` value.
- **Resolution**: took the incoming tests and dropped the `Errors.NONE` arguments. Kept 4.1's `LogReadResult` import.

### [#922] - test the inkless tag suffix

**File**: `clients/.../utils/internals/AppInfoParserTest.java` (deleted on 4.1)
- **Conflict**: on 4.1 the test is `clients/.../utils/AppInfoParserTest.java`. The main class change applied to `utils/AppInfoParser.java` by rename detection.
- **Resolution**: applied the test hunk to the 4.1 path.

### [#923] - Gradle caching and test shards

**File**: [`.github/workflows/inkless.yml`]
- **Conflict**: main moves the jOOQ check to its own job, and 4.1 runs JUnit on JDK 17 and 23.
- **Resolution**: took the incoming workflow but kept the `[ 17, 23 ]` matrix. The `jooq-check` job uses JDK 23, because Gradle 8.14 on 4.1 doesn't run on JDK 25.

### [#924] - shorten the poll intervals of cluster tests

**Files**: [`InklessConsolidatedDisklessReassignmentTest.java`], [`InklessConsolidatedDisklessTopicsTest.java`], [`InklessUntieredDisklessMigrationTest.java`]
- **Conflict**: the follower thread pool property again.
- **Resolution**: set the task interval to 1000 ms and kept 4.1's thread pool lines.

---

## Compilation errors

All the errors are in tests. The fixes are in one sync(compile) commit.

| # | File | Error | Cherry-pick | Fix | Status |
|---|------|-------|-------------|-----|--------|
| 1 | [`DelayedFetchTest.scala`], [`ReplicaManagerInklessTest.scala`] | `LogReadResult` takes no `Errors` | [#907], [#911] | `Optional.empty()` for the exception, or the 8-argument constructor | Fixed |
| 2 | [`DelayedFetchTest.scala`] | `DelayedFetch` takes a `Seq` of partition status | [#907] | built the status as a `Seq` | Fixed |
| 3 | [`DelayedFetchTest.scala`], [`ReplicaManagerInklessTest.scala`] | `RemoteStorageFetchInfo` takes a `TopicPartition` | [#907] | `tp.topicPartition` | Fixed |
| 4 | [`ReplicaManagerInklessTest.scala`] | `makeLeader` and `makeFollower` have no `isNew` parameter | [#896], [#901], [#903], [#904] | `partitionState(...)` and no `isNew` | Fixed |
| 5 | [`ReplicaManagerInklessTest.scala`] | `HostedPartition.Online` takes no type parameter | [#896] | `HostedPartition.Online` | Fixed |
| 6 | [`InklessTopicTypeSwitcherClusterTest.java`] | `org.apache.kafka.raft.KRaftConfigs` doesn't exist | [#904] | `org.apache.kafka.server.config.KRaftConfigs` | Fixed |
| 7 | [`ReplicaManagerInklessTest.scala`] | `TierStateMachine.start` takes 3 arguments | [#905] | `startTierStateMachine` with a stubbed `fetchEarliestLocalOffset` | Fixed |
| 8 | [`ConsolidationFetcherThreadTest.scala`] | the file doesn't import `LogConfig` | [#927] | full name, as the rest of the file does | Fixed |

## Test adaptation

`ReplicationControlManagerInklessTest.testAlterDisklessSwitchRejectsAnElectionThatWouldCompleteAReassignment` ([#882]) fails on 4.1 because the election succeeds. On 4.1, `PartitionReassignmentReplicas` completes a reassignment only once every target replica is in the ISR, and main completes it once the adding replicas are in the ISR. With the adding replica as the only ISR member, the 4.1 builder elects the removing replica and keeps the reassignment staged, which is the safe outcome. A sync(test) commit puts all target replicas in the ISR. The test then exercises the rejection.

## Build notes

The 4.1 build rewrites the committed jOOQ sources. Restore `storage/inkless/src/main/jooq` after each build. [#916] adds Flyway migration `V33` with its jOOQ sources. The restore keeps those sources.

---

## Verification

All builds and tests ran with JDK 17 at [ff2f6bffe1].

- Compile: the main and test sources of `clients`, `metadata`, `storage:inkless`, `core`, and `tools`.
- Checks: `spotlessCheck`, checkstyle for `clients`, `metadata`, `storage:inkless`, `core`, and `tools`, and spotbugs for `core`, `metadata`, and `storage:inkless` pass.
- `:storage:inkless:test`: 1504 tests pass, including the Postgres and S3 integration tests.
- `metadata`: `ReplicationControlManagerInklessTest`, `ConfigurationControlManagerTest`, `TopicImageNodeTest`, and `PartitionRegistrationTest` pass.
- `core`: `ReplicaManagerInklessTest`, `DelayedFetchTest`, `DisklessFetchOffsetRouterTest`, `DynamicConfigChangeTest`, `InklessControlPlaneConnectionStringValidatorTest`, `ConsolidatedDisklessLogPrunerTest`, `ConsolidationFetcherThreadTest`, and `DisklessLeaderEndPointTest` pass.
- `core` cluster tests: `InklessTopicTypeSwitcherClusterTest`, `InklessConsolidatedDisklessTopicsTest`, `InklessConsolidatedDisklessReassignmentTest`, `InklessUntieredDisklessMigrationTest`, `InklessControlPlaneOutageClusterTest`, and `InklessControlPlaneMigrationLockClusterTest` pass.
- `TopicSwitchCommandTest` (`tools`) and `AppInfoParserTest` (`clients`) pass.

The full `make test` suite didn't run.

## Summary

| Result | Count |
|--------|-------|
| Cherry-picked cleanly | 24 |
| Cherry-picked with conflicts | 9 |
| Skipped (not applicable) | 1 ([#919]) |
| Failed | 0 |

---

## CI follow-up

- [ca375e2131] (`fix(inkless:build): skip jOOQ generation in make docs`) reached `main` inside the upstream sync merge [#897], so [`branch-consistency.sh`] doesn't list it. Without it, the `make docs` step of `Compile and Check Java` regenerates the jOOQ sources under JDK 17. JDK 17 drops the `this-escape` suppression, and the job fails on the dirty tree. The commit applies cleanly after the 33 picks. With it, `make docs` under JDK 17 leaves the tree clean.

[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[124717430b]: https://github.com/aiven/inkless/commit/124717430b44db37993bc4058d8d63c497ea1f81
[#927]: https://github.com/aiven/inkless/pull/927
[inkless-4.1.2-0.52]: https://github.com/aiven/inkless/tree/inkless-4.1.2-0.52
[inkless-release-0.53]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.53
[inkless-release-0.52..124717430b]: https://github.com/aiven/inkless/compare/inkless-release-0.52...124717430b44db37993bc4058d8d63c497ea1f81
[#919]: https://github.com/aiven/inkless/pull/919
[`inkless-sync/main-sync.sh`]: ../main-sync.sh
[`branch-consistency.sh`]: ../branch-consistency.sh
[7f5b4b311f]: https://github.com/aiven/inkless/commit/7f5b4b311f0dc08cf416d6b0104ec96219d82dc3
[#882]: https://github.com/aiven/inkless/pull/882
[15c50d5304]: https://github.com/aiven/inkless/commit/15c50d53047fda709186f73fd03d4be18b579c25
[#889]: https://github.com/aiven/inkless/pull/889
[2929e6794c]: https://github.com/aiven/inkless/commit/2929e6794c5c0591507f3d1937a40b4aa7a733f8
[#885]: https://github.com/aiven/inkless/pull/885
[b76e2f8459]: https://github.com/aiven/inkless/commit/b76e2f845956a660af461daca31ab75b0c3092e7
[#895]: https://github.com/aiven/inkless/pull/895
[37a24af147]: https://github.com/aiven/inkless/commit/37a24af147b9f4d09f2204ae97885ed962b300b0
[#894]: https://github.com/aiven/inkless/pull/894
[92381fb425]: https://github.com/aiven/inkless/commit/92381fb425c69555ed6edc0d6a0b88af7891b1db
[#896]: https://github.com/aiven/inkless/pull/896
[241ca2b24b]: https://github.com/aiven/inkless/commit/241ca2b24b8af4b7e7cfd08265ec98922c2440de
[#899]: https://github.com/aiven/inkless/pull/899
[3e6930df46]: https://github.com/aiven/inkless/commit/3e6930df4660596e07427dfe694cec8eb1e4b5af
[#901]: https://github.com/aiven/inkless/pull/901
[33baf7690a]: https://github.com/aiven/inkless/commit/33baf7690a490f17373fd175cee78dd3b598c515
[#904]: https://github.com/aiven/inkless/pull/904
[72e42cd527]: https://github.com/aiven/inkless/commit/72e42cd527f9aa5b0a6026317f2c7cbe426924ff
[#898]: https://github.com/aiven/inkless/pull/898
[55409b00a6]: https://github.com/aiven/inkless/commit/55409b00a642f83bd2d73b7897ddff1c4f2cd7f6
[#900]: https://github.com/aiven/inkless/pull/900
[b3a0562bea]: https://github.com/aiven/inkless/commit/b3a0562beaa41d6b5ee51bae277ab0a7fdb56a4f
[#903]: https://github.com/aiven/inkless/pull/903
[0ab94153e5]: https://github.com/aiven/inkless/commit/0ab94153e5430eb243aaa8f6fe8cbd454c0cd630
[#907]: https://github.com/aiven/inkless/pull/907
[f9fbc1c563]: https://github.com/aiven/inkless/commit/f9fbc1c56343dfe580488ed28f912ae37f7b30b3
[#909]: https://github.com/aiven/inkless/pull/909
[a37422bef6]: https://github.com/aiven/inkless/commit/a37422bef6079057ee444045adc50cb9e5e033a7
[#887]: https://github.com/aiven/inkless/pull/887
[3c784a528a]: https://github.com/aiven/inkless/commit/3c784a528accbae71945eced7db5a8a6eb7ff739
[#905]: https://github.com/aiven/inkless/pull/905
[ac46047401]: https://github.com/aiven/inkless/commit/ac460474019b563c2a1209fe8a365c0aa6cc73d1
[#908]: https://github.com/aiven/inkless/pull/908
[c01b3f94d4]: https://github.com/aiven/inkless/commit/c01b3f94d487463ebb54e6f72ecbab8336c60e86
[#913]: https://github.com/aiven/inkless/pull/913
[9a4923ffc6]: https://github.com/aiven/inkless/commit/9a4923ffc64bd06ae528e974fe520acb6cb87a68
[#906]: https://github.com/aiven/inkless/pull/906
[149e3e1c7d]: https://github.com/aiven/inkless/commit/149e3e1c7ddb358aded2a06d51a1a9d7dea53514
[#915]: https://github.com/aiven/inkless/pull/915
[7616ca36ed]: https://github.com/aiven/inkless/commit/7616ca36eda5e87e808c9f9cddad17b161ee801f
[#918]: https://github.com/aiven/inkless/pull/918
[c730503370]: https://github.com/aiven/inkless/commit/c73050337040ff63dc798996223f279b6fc7effd
[#922]: https://github.com/aiven/inkless/pull/922
[3115387873]: https://github.com/aiven/inkless/commit/311538787383610cea679e4ec222bd5bd1efe60f
[#911]: https://github.com/aiven/inkless/pull/911
[80fcbadff9]: https://github.com/aiven/inkless/commit/80fcbadff9672b56ec581a040e14bb93facb872f
[#921]: https://github.com/aiven/inkless/pull/921
[f9ebbbbd4e]: https://github.com/aiven/inkless/commit/f9ebbbbd4eea214f8d030fd602bb0f8f1dfe3dec
[#910]: https://github.com/aiven/inkless/pull/910
[f59eee6e1a]: https://github.com/aiven/inkless/commit/f59eee6e1a572de8fab956ddcb31ca483139a2d9
[#923]: https://github.com/aiven/inkless/pull/923
[c8ab585a31]: https://github.com/aiven/inkless/commit/c8ab585a31848e158b2e9181742522d75d3cdf9b
[#924]: https://github.com/aiven/inkless/pull/924
[8f7e180196]: https://github.com/aiven/inkless/commit/8f7e180196dc4cd2f73df2d743b74ceef43fb42f
[#928]: https://github.com/aiven/inkless/pull/928
[84554137b1]: https://github.com/aiven/inkless/commit/84554137b1fae7bba5606f1e456aba8d16c84a13
[#916]: https://github.com/aiven/inkless/pull/916
[1f3e0adca0]: https://github.com/aiven/inkless/commit/1f3e0adca064a0aefed1137102415be2ee48ac00
[#926]: https://github.com/aiven/inkless/pull/926
[5fe376a932]: https://github.com/aiven/inkless/commit/5fe376a93276c2b9a6a47eadfccde70bc081aca8
[#917]: https://github.com/aiven/inkless/pull/917
[6969213574]: https://github.com/aiven/inkless/commit/69692135748583a305514ea6703414ef7fa88985
[#933]: https://github.com/aiven/inkless/pull/933
[`.github/workflows/inkless.yml`]: ../../.github/workflows/inkless.yml
[`InklessConsolidatedDisklessReassignmentTest.java`]: ../../core/src/test/java/kafka/server/InklessConsolidatedDisklessReassignmentTest.java
[`InklessConsolidatedDisklessTopicsTest.java`]: ../../core/src/test/java/kafka/server/InklessConsolidatedDisklessTopicsTest.java
[`InklessUntieredDisklessMigrationTest.java`]: ../../core/src/test/java/kafka/server/InklessUntieredDisklessMigrationTest.java
[`DelayedFetchTest.scala`]: ../../core/src/test/scala/integration/kafka/server/DelayedFetchTest.scala
[`ReplicaManagerInklessTest.scala`]: ../../core/src/test/scala/unit/kafka/server/ReplicaManagerInklessTest.scala
[`InklessTopicTypeSwitcherClusterTest.java`]: ../../core/src/test/java/kafka/server/InklessTopicTypeSwitcherClusterTest.java
[`ConsolidationFetcherThreadTest.scala`]: ../../core/src/test/scala/io/aiven/inkless/consolidation/ConsolidationFetcherThreadTest.scala
[ff2f6bffe1]: https://github.com/aiven/inkless/commit/ff2f6bffe10d7742592322ed77b43baa184f9c9c
[ca375e2131]: https://github.com/aiven/inkless/commit/ca375e2131371f1995facedfb379342cb0ac212d
[#897]: https://github.com/aiven/inkless/pull/897
