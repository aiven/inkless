# Cherry-pick session: `inkless-4.4`

## Session info
- **Date**: 2026-12-03
- **Source**: origin/main (124717430b, #927)
- **Target**: inkless-4.4
- **Base**: `origin/inkless-4.4` at b99131b498, the upstream 4.4.0 merge (#920). The branch has no Inkless tag yet.
- **Status**: complete, for `inkless-release-0.53`, the first release of the 4.4 line

---

## Commits to cherry-pick

`inkless-4.4` holds every `main` commit up to #922. The following table lists the `main` commits after it.

| Order | Hash | Pull request | Subject | Status |
|---|------|-----|---------|--------|
| 1 | 3115387873 | #911 | `fix(inkless:consolidation): skip the diskless supplement when the local read ends mid-batch [KC-876]` | Applied |
| 2 | 80fcbadff9 | #921 | `fix(inkless:test): eliminate KRaft topic metadata propagation races in integration tests` | Applied |
| 3 | f9ebbbbd4e | #910 | `feat(inkless:control-plane): add standby circuit breaker with primary fallback [KC-858]` | Applied |
| 4 | f59eee6e1a | #923 | `ci(inkless): fix Gradle caching, add PR cancellation, and shard tests` | Applied |
| 5 | c8ab585a31 | #924 | `test(inkless): speed up Postgres test setup and cluster test poll intervals` | Applied |
| 6 | 8f7e180196 | #928 | `fix(inkless:docker): bump the tiered-storage plugin to 1.2.1 in images` | Applied |
| 7 | 84554137b1 | #916 | `fix(inkless:switch): keep DeleteRecords below the log start from regressing EARLIEST [KC-879]` | Applied |
| 8 | 1f3e0adca0 | #926 | `ci(inkless): tighten upstream CI triggers and build edge tarball once` | Applied |
| 9 | 5fe376a932 | #917 | `fix(inkless:test): query topic state from a controller host in switch tests` | Applied |
| 10 | 6969213574 | #933 | `fix(inkless:ci): limit main cache writers and run validate in parallel with tests` | Applied |
| 11 | 124717430b | #927 | `fix(inkless:switch): advance the leader's local log start past the seal on DeleteRecords [KC-880]` | Applied |

Every commit applied without a conflict.

---

## Conflict resolution log

None.

---

## Compilation errors

None. The branch doesn't need a `sync(compile)` commit.

---

## Verification

Each run uses JDK 17 and `--max-workers=4`:

- `:storage:inkless:compileTestJava` and `:core:compileTestScala` pass.
- Checkstyle and SpotBugs pass for `storage:inkless` and `core`. Upstream 4.4 already excludes `kafka.server.ReplicaManager` from SpotBugs.
- `:storage:inkless:test` passes: 1,504 tests.
- The `core` tests that the picks add or change pass: 532 tests in `InklessConsolidatedDisklessReassignmentTest`, `InklessConsolidatedDisklessTopicsTest`, `InklessControlPlaneMigrationLockClusterTest`, `InklessTopicTypeSwitcherClusterTest`, `InklessUntieredDisklessMigrationTest`, `ReplicaManagerInklessTest`, and `io.aiven.inkless.consolidation`.
- The JDK 17 build rewrites the jOOQ sources without the `this-escape` suppression. Revert those files before you commit.

---

## Notes

- Onboard the branch in the release run with `extra_branches=inkless-4.4`. Later releases discover it from the `inkless-4.4.0-0.53` tag.
