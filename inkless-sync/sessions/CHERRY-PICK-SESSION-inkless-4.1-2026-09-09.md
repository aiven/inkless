# Cherry-pick Session: [inkless-4.1]

## Session Info
- **Date**: 2026-09-09
- **Source**: origin/main ([72e432f6fb], [#789])
- **Target**: [inkless-4.1]
- **Base**: [2ae259b970] (inkless-4.1.1-0.47)
- **Status**: Complete

---

## Commits to Cherry-pick

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [f2042aa116] | [#764] | docs(inkless:release): add 0.47 changelog entry | Applied |
| 2 | [d7ded0f603] | [#765] | fix(inkless:build): stop reusing inklessTag as both the override key and the resolved value [KC-384] | Applied |
| 3 | [1c39908f9d] | [#767] | fix(inkless:metadata): accept pipe as a client.id AZ separator | Applied |
| 4 | [187e6213ff] | [#762] | fix(inkless:fetch): preserve legacy fetch request partition identity in response [KC-353] | Applied |
| 5 | [f93145ff32] | [#766] | feat(inkless:control-plane): enable batch coalescing by default | Applied |
| 6 | [b1fcb5f6f7] | [#750] | fix(inkless:control_plane): make the diskless fetch budget fair across partitions [KC-407] | Applied |
| 7 | [4925b82ccc] | [#769] | feat(inkless:consume): default the lagging request-rate limit off, cap batches per partition | Applied |
| 8 | [d29cce09d1] | [#777] | chore(inkless:ci): drop nightly workflow, schedule system tests instead | Applied |
| 9 | [17511cb7d8] | [#775] | fix(inkless:gcs): count batch object deletions in metrics [KC-483] | Applied |
| 10 | [fa2d0dd2b9] | [#774] | fix(inkless:consume): serve consumer reads from a lagging AZ replica [KC-461] | Applied |
| 11 | [7eec2c8373] | [#772] | fix(inkless:consume): size fetch buffers to the payload [KC-481] | Applied |
| 12 | [58aed69133] | [#778] | fix(inkless:storage): report an oversized fetch as a storage failure [KC-481] | Applied |
| 13 | [ea1dc9b0ed] | [#702] | docs(inkless:consolidation): Diskless Consolidation documentation | Applied |
| 14 | [3a00358ce4] | [#781] | fix(inkless:gcs): narrow fetch length before opening the reader | Applied |
| 15 | [a6716f7037] | [#782] | feat(inkless:delete): soft-delete diskless topics and purge in the background [KC-349] | Applied |
| 16 | [6c57f5aadf] | [#785] | test(inkless:consolidation): tolerate re-delivery in the consume check | Applied |
| 17 | [f7e7412d14] | [#783] | feat(inkless:storage): bound and shorten the GCS upload path | Applied |
| 18 | [94fe3a0a02] | [#788] | fix(inkless:ci): update Inkless CI workflow and JUnit catalog parsing | Applied |
| 19 | [5fa6669803] | [#784] | feat(inkless:consume): measure the fetch data phase and its queueing [KC-446] | Applied |
| 20 | [470d46973e] | [#794] | fix(inkless:release): exclude sync-tooling commits from the branch-consistency gate | Applied |
| 21 | [095cf08133] | [#787] | refactor(inkless:consume): drop four never-recorded fetch metrics | Applied |
| 22 | [5693b9d4a2] | [#792] | fix(inkless:delete): do not sleep inside the topic purger tick [KC-349] | Applied |
| 23 | [8d97bb4235] | [#793] | fix(inkless:ci): copy integrationTest JUnit XML into build/junit-xml | Applied |
| 24 | [62e4c51047] | [#791] | feat(inkless:storage): default S3 API call timeouts to 2s and 1s | Applied |
| 25 | [72e432f6fb] | [#789] | fix(inkless:storage): count retried GCS error responses | Applied |

Excluded by the gate (sync tooling): [#768], [#770], [#776], [#780]. [#773] sync(ci) excluded by the existing rule.

---

## Conflict Resolution Log

### [#750] - fix(inkless:control_plane): make the diskless fetch budget fair across partitions [KC-407]

**File**: [`core/src/main/scala/kafka/server/DelayedFetch.scala`] (2 hunks)
- **Conflict**: main's `tryCompleteDiskless` and `onComplete` iterate a `util.LinkedHashMap` via `.asScala` / `.asScala.iterator`; 4.1 holds `fetchPartitionStatus` and `disklessFetchPartitionStatus` as `Seq[(TopicIdPartition, FetchPartitionStatus)]`.
- **Resolution**: kept 4.1's `Seq` code in both hunks; carried over the "probe is unbudgeted" comment; dropped the LinkedHashMap-iterator comment.
- **Reason**: [#750] requires request order to reach `ReplicaManager.fetchDisklessMessages`. `Seq.map` preserves order, so 4.1 already satisfies the invariant; the iterator rewrite exists only to avoid `Map.map` rebuilding a `HashMap`, which does not apply to a `Seq`.

### [#777] - chore(inkless:ci): drop nightly workflow, schedule system tests instead

**Files**: `.github/workflows/inkless-nightly.yml` (deleted by pick, modified on 4.1), [`.github/workflows/inkless-system-tests.yml`]
- **Resolution**: `git rm` the nightly workflow; took the pick's [`inkless-system-tests.yml`]. Both now match origin/main.
- **Reason**: same as 4.2: 4.1 never received [#773] (gate-excluded `sync(ci)` commit) that [#777] builds on. No branch-specific content.

### [#774] - fix(inkless:consume): serve consumer reads from a lagging AZ replica [KC-461]

**File**: [`core/src/main/scala/kafka/server/DelayedFetch.scala`]
- **Conflict**: `tryComplete` loop. main: `classicFetchPartitionStatus.forEach { (tp, fs) =>` over a Java map; 4.1: `foreach { case (tp, fs) =>` over a `Seq`, one indent level deeper.
- **Resolution**: kept 4.1's loop shape and inserted the two [#774] edits at 4.1 indentation: `fetchOnlyFromLeader` via `replicaReadAllowed.getOrElseUpdate(... allowsOlderConsumerReplicaRead ...)`, and the `isBelowSealAndAheadOfLocalLog` guard ahead of case F. `private val replicaReadAllowed` auto-merged; `mutable` resolves through the existing `scala.collection._` import.

**File**: [`core/src/main/scala/kafka/server/ReplicaManager.scala`]
- **Conflict**: import block, same as 4.2. Took the pick's metric-name import; kept 4.1's `{InklessMetadataView, KRaftMetadataCache}`.

**File**: [`core/src/test/scala/unit/kafka/server/ReplicaManagerInklessTest.scala`]
- **Conflict**: `org.apache.kafka.storage.internals.log.{...}` import line. Union of both sides (main adds `LogReadInfo`, `LogReadResult`; 4.1 side had no extra symbols).

### [#788] - fix(inkless:ci): update Inkless CI workflow and JUnit catalog parsing

**File**: [`.github/workflows/inkless.yml`]
- **Conflict**: JOOQ generation step: JDK 25 / `setup-java@v5` (main) vs JDK 23 / `setup-java@v4` (4.1).
- **Resolution**: kept 4.1's JDK 23 step. Auto-merged parts taken as-is (`checkout@v5`, `./.github/actions/setup-python` which exists on 4.1, junit catalog export step). Adjusted the two "only run on java N" comments to 23 to match 4.1's `[17, 23]` matrix.
- **Reason**: 4.1 CI runs Java 17/23; the JDK 25 move belongs to trunk.

---

## Compilation Errors

| # | File:Line | Error | Cherry-pick | Fix | Status |
|---|-----------|-------|-------------|-----|--------|
| 1 | core/src/test/java/kafka/server/PreKip392FetchClient.java:26 | package org.apache.kafka.common.record.internal does not exist (same as 4.2) | [#774] | import org.apache.kafka.common.record.Record (separate sync(compile) commit) | Fixed |
| 3 | core/src/test/scala/integration/kafka/server/DelayedFetchTest.scala:312,322 | type LinkedHashMap is not a member of package util (DelayedFetch takes Seq on 4.1) | [#750] | build disklessFetchPartitionStatus as Seq, classic as Seq.empty (sync(test) commit) | Fixed |
| 4 | core/src/test/scala/unit/kafka/server/ReplicaManagerInklessTest.scala:68 and 7 ctor sites | LogReadResult not in storage.internals.log; ctor last arg Errors not accepted | [#774] | drop LogReadResult from storage import (already imported from org.apache.kafka.server); drop Errors.NONE; OFFSET_OUT_OF_RANGE -> Optional.of[Throwable](OffsetOutOfRangeException) (same sync(test) commit) | Fixed |
| 2 | core/src/main/scala/kafka/server/ReplicaManager.scala:3224 | multiple constructors for LogReadResult: last arg Errors not accepted | [#774] | Optional.empty[Throwable]() in place of Errors.NONE (separate sync(compile) commit) | Fixed |

---

## Verification

- [x] make fmt: no changes
- [x] make build (BUILD SUCCESSFUL)
- [x] make test (all three gradle invocations BUILD SUCCESSFUL, no failed tests; the adapted [#750] fetch-order test and the [#774] ReplicaManagerInklessTest cases ran and passed)
- [x] branch-consistency.sh --check against the local head: 0 actionable missing, 2 old
- [x] [#794], [#787], [#792], [#793], [#791], [#789] applied clean after the first push; compile of storage:inkless and core main+test, then the tests these commits touch (TopicPurgerMockedTest, MetricCollectorTest, S3ClientBuilderTest, S3StorageConfigTest, GcsErrorHandlingTest, S3ErrorMetricsTest, InklessDisklessTopicDeleteTest): all passed.

[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[72e432f6fb]: https://github.com/aiven/inkless/commit/72e432f6fbb3e76b4741c9633253341029ce0496
[#789]: https://github.com/aiven/inkless/pull/789
[2ae259b970]: https://github.com/aiven/inkless/commit/2ae259b970af6a79caf0efcf1830038f7ee12c15
[f2042aa116]: https://github.com/aiven/inkless/commit/f2042aa11659643852383200f655276660e5cb0f
[#764]: https://github.com/aiven/inkless/pull/764
[d7ded0f603]: https://github.com/aiven/inkless/commit/d7ded0f6036fc08c42cc7de385c5bd9556bd364c
[#765]: https://github.com/aiven/inkless/pull/765
[1c39908f9d]: https://github.com/aiven/inkless/commit/1c39908f9dec09dfebc46f6cb374e0621b38f4fb
[#767]: https://github.com/aiven/inkless/pull/767
[187e6213ff]: https://github.com/aiven/inkless/commit/187e6213fff57795e4a76feca9e44168938e151e
[#762]: https://github.com/aiven/inkless/pull/762
[f93145ff32]: https://github.com/aiven/inkless/commit/f93145ff32453093eea09ef4ab12cc24b96ee952
[#766]: https://github.com/aiven/inkless/pull/766
[b1fcb5f6f7]: https://github.com/aiven/inkless/commit/b1fcb5f6f7849e4203af0cfefe6d226175b43af0
[#750]: https://github.com/aiven/inkless/pull/750
[4925b82ccc]: https://github.com/aiven/inkless/commit/4925b82cccca536148979c9a3eebaf16ec9dc372
[#769]: https://github.com/aiven/inkless/pull/769
[d29cce09d1]: https://github.com/aiven/inkless/commit/d29cce09d1c3a057cbff0e5fe24bce616c22ec1a
[#777]: https://github.com/aiven/inkless/pull/777
[17511cb7d8]: https://github.com/aiven/inkless/commit/17511cb7d8ee1101c6f48184e159e30dc8c236e8
[#775]: https://github.com/aiven/inkless/pull/775
[fa2d0dd2b9]: https://github.com/aiven/inkless/commit/fa2d0dd2b9e0c36be3fcd2bba9440890284ae019
[#774]: https://github.com/aiven/inkless/pull/774
[7eec2c8373]: https://github.com/aiven/inkless/commit/7eec2c83734789ad47f4d0ee4909209119477158
[#772]: https://github.com/aiven/inkless/pull/772
[58aed69133]: https://github.com/aiven/inkless/commit/58aed691333d9f893d9af1446313539615db65b6
[#778]: https://github.com/aiven/inkless/pull/778
[ea1dc9b0ed]: https://github.com/aiven/inkless/commit/ea1dc9b0ed7b9d2ddd23e0671d06d4d852efa6a6
[#702]: https://github.com/aiven/inkless/pull/702
[3a00358ce4]: https://github.com/aiven/inkless/commit/3a00358ce4cc92b5e9861753ca96091af6fcb76e
[#781]: https://github.com/aiven/inkless/pull/781
[a6716f7037]: https://github.com/aiven/inkless/commit/a6716f703723bc52368638e88d595a20049ed137
[#782]: https://github.com/aiven/inkless/pull/782
[6c57f5aadf]: https://github.com/aiven/inkless/commit/6c57f5aadffc876ddb5a430d3efa834f10190ba5
[#785]: https://github.com/aiven/inkless/pull/785
[f7e7412d14]: https://github.com/aiven/inkless/commit/f7e7412d1479b0b2178033c3aa2a10dd67fae2a7
[#783]: https://github.com/aiven/inkless/pull/783
[94fe3a0a02]: https://github.com/aiven/inkless/commit/94fe3a0a02fc4ee51f090d415ed8ba70e710bbdb
[#788]: https://github.com/aiven/inkless/pull/788
[5fa6669803]: https://github.com/aiven/inkless/commit/5fa6669803c53b896cb64cace43384d72edcdbd5
[#784]: https://github.com/aiven/inkless/pull/784
[470d46973e]: https://github.com/aiven/inkless/commit/470d46973eea625ba72c6588e6f2e4f101db9119
[#794]: https://github.com/aiven/inkless/pull/794
[095cf08133]: https://github.com/aiven/inkless/commit/095cf081333e987b4e6649df1861c8935c10e35b
[#787]: https://github.com/aiven/inkless/pull/787
[5693b9d4a2]: https://github.com/aiven/inkless/commit/5693b9d4a20a8f184561dd44a736187b82cb080b
[#792]: https://github.com/aiven/inkless/pull/792
[8d97bb4235]: https://github.com/aiven/inkless/commit/8d97bb423549c4a4319e5afebbbee995e1c9bbde
[#793]: https://github.com/aiven/inkless/pull/793
[62e4c51047]: https://github.com/aiven/inkless/commit/62e4c510478d9213a0fdc5ae482c424650036d57
[#791]: https://github.com/aiven/inkless/pull/791
[#768]: https://github.com/aiven/inkless/pull/768
[#770]: https://github.com/aiven/inkless/pull/770
[#776]: https://github.com/aiven/inkless/pull/776
[#780]: https://github.com/aiven/inkless/pull/780
[#773]: https://github.com/aiven/inkless/pull/773
[`core/src/main/scala/kafka/server/DelayedFetch.scala`]: ../../core/src/main/scala/kafka/server/DelayedFetch.scala
[`.github/workflows/inkless-system-tests.yml`]: ../../.github/workflows/inkless-system-tests.yml
[`inkless-system-tests.yml`]: ../../.github/workflows/inkless-system-tests.yml
[`core/src/main/scala/kafka/server/ReplicaManager.scala`]: ../../core/src/main/scala/kafka/server/ReplicaManager.scala
[`core/src/test/scala/unit/kafka/server/ReplicaManagerInklessTest.scala`]: ../../core/src/test/scala/unit/kafka/server/ReplicaManagerInklessTest.scala
[`.github/workflows/inkless.yml`]: ../../.github/workflows/inkless.yml
