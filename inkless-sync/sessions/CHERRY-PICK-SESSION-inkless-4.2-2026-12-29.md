# Cherry-pick session: `inkless-4.2`

## Session info
- **Date**: 2026-12-29
- **Source**: origin/main (4caf4ca8f1, #990)
- **Target**: inkless-4.2
- **Base**: inkless-4.2.2-0.53
- **Branch**: `inkless-4.2-0.54`
- **Status**: prepared for `inkless-release-0.54` in #993

---

## Commits to cherry-pick

The range is `inkless-release-0.53..4caf4ca8f1` on the first parent of `main`. It has no sync merges. #990 merged after the other 31 commits were picked, so it comes after the `sync` commits on the branch.

| Order | Hash | Pull request | Subject | Status |
|---|------|-----|---------|--------|
| 1 | 842fdc1214 | #938 | `docs(inkless:release): add the 0.52 changelog` | Applied |
| 2 | 2ae7246018 | #939 | `docs(inkless:release): add the 0.53 cherry-pick sessions and the 4.4 branch` | Applied |
| 3 | 9608851e1a | #940 | `docs(inkless:release): add the 0.53 changelog` | Applied |
| 4 | 5b98caaa44 | #930 | `fix(inkless:consolidation): flush the cross-tier log start report on stop [KC-882]` | Applied |
| 5 | d22c2d9d50 | #931 | `fix(inkless:delete-records): fail DeleteRecords when the cross-tier advance fails [KC-883]` | Applied |
| 6 | dda1e305a4 | #929 | `fix(inkless:consolidation): skip the last tiered offset path for consolidating replicas [KC-884]` | Applied |
| 7 | 7812132162 | #946 | `fix(inkless:consume): log and count failed object reads behind KAFKA_STORAGE_ERROR` | Applied |
| 8 | 4515a71521 | #948 | `fix(inkless:consolidation): stop logging diskless KAFKA_STORAGE_ERROR as KafkaStorageException [KC-911]` | Applied (conflict) |
| 9 | c9699353b8 | #949 | `perf(inkless:control-plane): skip unnecessary partition scans in find_batches_v2 [KC-912]` | Applied |
| 10 | 9326463781 | #950 | `fix(inkless:consolidation): decouple consolidation fetches from BrokerTopicMetrics [KC-909]` | Applied |
| 11 | 9231f5fd26 | #952 | `feat(inkless:consolidation): add broker-level consolidation lag breadth, max, and age gauges [KC-910]` | Applied (conflict) |
| 12 | b8e0b4547d | #947 | `fix(inkless:consolidation): report the cross-tier log start before deleting remote segments [KC-897]` | Applied (conflict) |
| 13 | 1ac277e41f | #953 | `fix(inkless:consume): bound physical cold-path object bytes per fetch [KC-903]` | Applied |
| 14 | 6c8d4ea529 | #954 | `fix(inkless:controller): start a diskless switch only when the override changes` | Applied |
| 15 | b16749b1f1 | #956 | `fix(inkless:consume): round-robin plan and cap lagging fetch objects [KC-927]` | Applied |
| 16 | 4bf66da314 | #959 | `fix(inkless:control-plane): detect a vanished control-plane host with TCP keepalive [KC-985]` | Applied |
| 17 | 71b08dc336 | #960 | `fix(inkless:control-plane): acquire one connection when a transaction can't begin [KC-984]` | Applied |
| 18 | b26a1dce6b | #961 | `fix(inkless:consolidation): prevent WAL-gap OFFSET_OUT_OF_RANGE spin loop and separate OOOR metrics [KC-928]` | Applied |
| 19 | 1f80b09cbc | #962 | `fix(inkless:produce): bound the commit backlog during a long control-plane outage [KC-971]` | Applied (conflict) |
| 20 | f5e314e40c | #963 | `fix(inkless:consume): wake the ListOffsets purgatory without a lock-order deadlock` | Applied |
| 21 | 534dab7bf0 | #975 | `fix(inkless:test): disable commit backlog limit in FileCleanerIntegrationTest` | Applied |
| 22 | fdfab32463 | #968 | `fix(inkless:control-plane): scope in-memory producer checks to the request epoch` | Applied |
| 23 | 2f3bf9caf2 | #977 | `fix(inkless:ci): do not fail summary jobs when a CI run is canceled` | Applied |
| 24 | 590dbe1847 | #972 | `fix(inkless:control-plane): accept idempotent sequence wraparound` | Applied (conflict) |
| 25 | da8ef894db | #973 | `fix(inkless:control-plane): skip producer checks for epoch -1 in in-memory plane` | Applied (conflict) |
| 26 | 97ccf5e977 | #974 | `fix(inkless:control-plane): drop older-epoch producer state on epoch bump` | Applied |
| 27 | fa8e0d2cd6 | #978 | `fix(inkless:produce): stop uploading diskless writes while commits fail fast [KC-973]` | Applied |
| 28 | ade30fe791 | #988 | `fix(inkless:control-plane): delete uploads whose commit transaction can't start [KC-1015]` | Applied |
| 29 | 81a39226cd | #989 | `docs(inkless): describe diskless produce during a control-plane outage [KC-1016]` | Applied |
| 30 | e8abea6c7c | #982 | `fix(inkless:consolidation): defer consumer fetch below the seal on a replica without a log` | Applied |
| 31 | f6599d0f69 | #983 | `fix(inkless:consume): scope diskless ListOffsets cancel to the partition` | Applied (conflict) |
| 32 | 4caf4ca8f1 | #990 | `fix(inkless:control-plane): inline deleting state in FindFilesToDeleteJob [KC-1010]` | Applied |

---

## Conflict resolution log

### #948

**File**: `core/.../ConsolidationFetcherThread.scala` (4.1 and 4.2), `ConsolidationFetcherThreadTest.scala`
- **Conflict**: imports.
- **Resolution**: added `Errors`, `KafkaStorageException`, `LogCaptureAppender`, and `Using`, and kept this branch's packages.

### #952

**File**: `core/.../ConsolidationFetcherThread.scala`
- **Conflict**: imports. `RecordBatch` is in `org.apache.kafka.common.record`.
- **Resolution**: imported it from there.

### #947

**File**: `core/.../BrokerServer.scala`, `storage/.../RemoteLogManagerTest.java`
- **Conflict**: the log start callback and imports. `LogManager#getLog` returns a Scala `Option` on this branch.
- **Resolution**: took the incoming callback and added `.toJava` to both `getLog` calls. Imported `TimeoutException` without main's `AbortedTxn`.

### #962

**File**: `storage/inkless/.../Writer.java`, `WriterMockedTest.java`
- **Conflict**: imports.
- **Resolution**: added `Errors` and kept this branch's record package.

### #972

**File**: `storage/inkless/.../CommitFileJobTest.java`
- **Conflict**: imports.
- **Resolution**: added `Errors` and kept this branch's record package.

### #973

**File**: `storage/inkless/.../InMemoryControlPlane.java`
- **Conflict**: static imports.
- **Resolution**: imported `NO_PRODUCER_EPOCH` from `org.apache.kafka.common.record.RecordBatch`.

### #983

**File**: `core/.../ReplicaManagerInklessTest.scala`
- **Conflict**: imports.
- **Resolution**: took the incoming `java.util.concurrent` import. A `sync(compile)` commit removes the unused `ConcurrentHashMap`.

---

## Compilation errors

| Item | File | Error | Fix |
|---|------|-------|-----|
| 1 | `ConsolidationMetrics.scala`, `ConsolidationFetcherThreadTest.scala`, `DisklessFetchOffsetRouterDeadlockTest.scala` | `record.internal` doesn't exist | imported from `org.apache.kafka.common.record` |
| 2 | `ConsolidationFetcherThread.scala` | `shouldFetchFromLastTieredOffset` overrides nothing (#929) | removed the override and its test |
| 3 | `ConsolidationFetcherThreadTest.scala`, `ReplicaManagerInklessTest.scala` | unused imports | removed `ReplicationConfigs` and `ConcurrentHashMap` |

#929 doesn't apply to 4.2: the branch has no `follower.fetch.last.tiered.offset.enable` path. The commit stays in the history, because the release workflow matches commits by PR number.

---

## Docs lint

A `sync(docs)` commit renames the `#` and `PR` table headings in the 0.53 session logs that #939 adds. The `Lint AI-written prose` check rejects them on the release PR.

---

## Verification

Each run uses JDK 17 and `--max-workers=4`, and excludes `generateJooqClasses`:

- `compileJava`, `compileScala`, `compileTestJava`, and `compileTestScala` pass.
- `spotlessCheck`, `checkstyleMain`, `checkstyleTest`, and `spotbugsMain` pass.
- `:storage:inkless:test`: 1,634 tests pass.
- `metadata`: `ReplicationControlManagerInklessTest`, 264 tests pass.
- `storage`: `RemoteLogManagerTest`, 117 tests pass.
- `core`: 655 tests pass in `io.aiven.inkless.consolidation`, `InklessConsolidatedDisklessTopicsTest`, `InklessTopicTypeSwitcherClusterTest`, `ReplicaManagerInklessTest`, `AbstractFetcherThreadTest`, `InklessBrokerServerRemoteLogStartOffsetTest`, and the `DisklessFetchOffsetRouter` tests.

On the first run, with 4.1 testing in parallel, `S3ThrottlingRecoveryTest.recoversAfterThrottlingUnderConcurrentLoad` failed once, and the `core` test JVM exited with status 1 during `InklessTopicTypeSwitcherClusterTest`, after 3 of its 14 tests passed. The S3 test passes alone, and so does the whole `core` set. The cause of the exit is unknown.

The `metadata`, `storage`, and `core` runs happened before the #990 pick. `check -x test` and `:storage:inkless:test` ran again with it, and pass.

The full `make test` suite didn't run.
