# Cherry-pick session: `inkless-4.2`

## Session info
- **Date**: 2026-12-03
- **Source**: origin/main (124717430b, #927)
- **Target**: inkless-4.2
- **Base**: inkless-4.2.2-0.52
- **Status**: complete, for `inkless-release-0.53`

---

## Commits to cherry-pick

#919 isn't in the table. `branch-consistency.sh` excludes it as sync tooling, and release branches don't read it.

| Order | Hash | Pull request | Subject | Status |
|---|------|-----|---------|--------|
| 1 | 7f5b4b311f | #882 | `feat(inkless:switch): elect a chosen replica in phase 1 of the classic-to-diskless switch [KC-717]` | Applied (conflict) |
| 2 | 15c50d5304 | #889 | `docs(inkless:switch): document how to move local logs past the old seal after lower-seal [KC-837]` | Applied |
| 3 | 2929e6794c | #885 | `test(inkless:switch): hold each switch step before injecting faults [KC-838]` | Applied |
| 4 | b76e2f8459 | #895 | `test(inkless:control-plane): wait for topic metadata before describing it [KC-855]` | Applied |
| 5 | 37a24af147 | #894 | `fix(inkless:ci): skip push runs on release-prep branches` | Applied |
| 6 | 92381fb425 | #896 | `fix(inkless:switch): stamp the diskless leader epoch on consumer fetches of a switched partition [KC-852]` | Applied (conflict) |
| 7 | 241ca2b24b | #899 | `fix(inkless:controller): reject a topic type flag that isn't true or false` | Applied |
| 8 | 3e6930df46 | #901 | `fix(inkless:switch): don't answer a classic epoch from a log that ends below the seal [KC-866]` | Applied |
| 9 | 33baf7690a | #904 | `fix(inkless:switch): answer OffsetsForLeaderEpoch on in-sync followers while the switch is pending [KC-870]` | Applied |
| 10 | 72e42cd527 | #898 | `fix(inkless:metadata): prefer controller leader for managed replicas [KC-869]` | Applied |
| 11 | 55409b00a6 | #900 | `fix(inkless:switch): return a diskless leader epoch with a diskless offset in ListOffsets [KC-865]` | Applied (conflict) |
| 12 | b3a0562bea | #903 | `fix(inkless:switch): reject DeleteRecords while the switch is pending or in phase 1 [KC-867]` | Applied |
| 13 | 0ab94153e5 | #907 | `fix(inkless:consolidation): don't supplement an empty local read of a consolidating partition [KC-848]` | Applied (conflict) |
| 14 | f9fbc1c563 | #909 | `chore(ci): skip CI Complete and Pull Request Reviewed outside apache/kafka` | Applied |
| 15 | a37422bef6 | #887 | `fix(inkless:test): load inkless_produce_consume_test without the Antithesis SDK` | Applied |
| 16 | 3c784a528a | #905 | `fix(inkless:switch): rebuild a follower below the seal when the leader's local log starts past it [KC-872]` | Applied |
| 17 | ac46047401 | #908 | `fix(inkless:switch): skip partitions in phase 1 in the consolidated log pruner [KC-878]` | Applied |
| 18 | c01b3f94d4 | #913 | `ci: add Dependabot for the inkless module dependencies` | Applied |
| 19 | 9a4923ffc6 | #906 | `fix(inkless:control-plane): guard against stale PostgreSQL standby reads [KC-859]` | Applied (conflict) |
| 20 | 149e3e1c7d | #915 | `fix(inkless:s3): switch default S3 retry mode to standard and record call-level timeouts [KC-874]` | Applied |
| 21 | 7616ca36ed | #918 | `chore(inkless:ci): add a single result job for branch rules` | Applied |
| 22 | c730503370 | #922 | `fix(inkless:test): test the inkless tag suffix without the baked version file` | Applied |
| 23 | 3115387873 | #911 | `fix(inkless:consolidation): skip the diskless supplement when the local read ends mid-batch [KC-876]` | Applied |
| 24 | 80fcbadff9 | #921 | `fix(inkless:test): eliminate KRaft topic metadata propagation races in integration tests` | Applied |
| 25 | f9ebbbbd4e | #910 | `feat(inkless:control-plane): add standby circuit breaker with primary fallback [KC-858]` | Applied |
| 26 | f59eee6e1a | #923 | `ci(inkless): fix Gradle caching, add PR cancellation, and shard tests` | Applied |
| 27 | c8ab585a31 | #924 | `test(inkless): speed up Postgres test setup and cluster test poll intervals` | Applied |
| 28 | 8f7e180196 | #928 | `fix(inkless:docker): bump the tiered-storage plugin to 1.2.1 in images` | Applied |
| 29 | 84554137b1 | #916 | `fix(inkless:switch): keep DeleteRecords below the log start from regressing EARLIEST [KC-879]` | Applied |
| 30 | 1f3e0adca0 | #926 | `ci(inkless): tighten upstream CI triggers and build edge tarball once` | Applied (conflict) |
| 31 | 5fe376a932 | #917 | `fix(inkless:test): query topic state from a controller host in switch tests` | Applied |
| 32 | 6969213574 | #933 | `fix(inkless:ci): limit main cache writers and run validate in parallel with tests` | Applied |
| 33 | 124717430b | #927 | `fix(inkless:switch): advance the leader's local log start past the seal on DeleteRecords [KC-880]` | Applied |

---

## Conflict resolution log

### #882 - elect a chosen replica in phase 1

**File**: `metadata/.../ReplicationControlManager.java`
- **Conflict**: the incoming side also adds `logPartitionChangeInfo`, which the release branch doesn't have.
- **Resolution**: added only `electPhaseOneLeader`.

### #896 - diskless leader epoch on consumer fetches

**File**: `metadata/.../metadata/KRaftMetadataCache.java`
- **Conflict**: the Java `KRaftMetadataCache` doesn't exist on the release branch.
- **Resolution**: ported the `initialDisklessLeaderEpoch` tagged field to the Scala `kafka.server.metadata.KRaftMetadataCache`, next to `lastClassicLeaderEpoch`.

### #900 - diskless leader epoch with a diskless offset in ListOffsets

**File**: `core/.../ReplicaManagerInklessTest.scala`
- **Conflict**: imports. The record classes are in `org.apache.kafka.common.record`.
- **Resolution**: kept `org.apache.kafka.common.record._` and added `ApiKeys`.

### #907 - empty local read of a consolidating partition

**File**: `core/.../DelayedFetchTest.scala`
- **Conflict**: imports from `org.apache.kafka.common.record.internal`.
- **Resolution**: imported `MemoryRecords`, `SimpleRecord`, and `TimestampType` from `org.apache.kafka.common.record`.

### #906 - stale PostgreSQL standby reads

**Files**: `core/.../DynamicBrokerConfig.scala`, `core/.../ConsolidationFetcherThreadTest.scala`
- **Conflict**: a Scaladoc line names `DynamicBrokerConfig.AllDynamicConfigs` on the release branch. The test imports come from `org.apache.kafka.common.record.internal`.
- **Resolution**: kept the release branch name with the new count of four configs. Imported `FileRecords.TimestampAndOffset` and the record classes from `org.apache.kafka.common.record`.

### #926 - upstream CI triggers

**File**: `.github/workflows/ci.yml`
- **Conflict**: the release branch lists `'4.2'` in the push branches.
- **Resolution**: took the `inkless-[0-9]+.[0-9]+` pattern and kept `'4.2'`.

---

## Compilation errors

| Item | File | Error | Cherry-pick | Fix | Status |
|---|------|-------|-------------|-----|--------|
| 1 | `metadata/.../ReplicationControlManager.java` | `PartitionChangeBuilder` takes no ELR argument | #882 | `setEligibleLeaderReplicasEnabled` | Fixed |
| 2 | `core/.../ReplicaManagerInklessTest.scala` | the 5-argument `TierStateMachine.start` doesn't exist | #905 | mock `fetchEarliestLocalOffset` and call the `startTierStateMachine` helper | Fixed |
| 3 | `core/.../ReplicaManagerInklessTest.scala` | `HostedPartition.Online` takes no type parameter | #896 | dropped `[Partition]` | Fixed |
| 4 | `core/src/test/java/kafka/server/InklessTopicTypeSwitcherClusterTest.java` | `org.apache.kafka.raft.KRaftConfigs` doesn't exist | #904 | import from `org.apache.kafka.server.config` | Fixed |
| 5 | `core/.../ConsolidationFetcherThreadTest.scala` | `LogConfig` not found | #927 | import `LogConfig` | Fixed |

## Test adaptations

| Item | Test | Failure | Cherry-pick | Fix |
|---|------|---------|-------------|-----|
| 1 | `ReplicationControlManagerInklessTest.testAlterDisklessSwitchRejectsAnElectionThatWouldCompleteAReassignment` | nothing thrown | #882 | On 4.2 a reassignment completes only when every target replica is in the ISR, because KAFKA-19975 isn't on the branch. The election of removing replica 0 keeps the staged reassignment. The test now puts all target replicas in the ISR. The controller then rejects the election as on `main`. The fix matches `inkless-4.1`. |

All fixes are in one sync(compile) commit.

---

## CI follow-up

- `ca375e2131` (`fix(inkless:build): skip jOOQ generation in make docs`) reached `main` inside the upstream sync merge #897, so `branch-consistency.sh` doesn't list it. Without it, the `make docs` step of `Compile and Check Java` regenerates the jOOQ sources under JDK 17. JDK 17 drops the `this-escape` suppression, and the job fails on the dirty tree. The commit applies cleanly after the 33 picks. With it, `make docs` under JDK 17 leaves the tree clean.
