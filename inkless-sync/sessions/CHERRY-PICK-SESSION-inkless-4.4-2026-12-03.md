# Cherry-pick session: `inkless-4.4`

## Session info
- **Date**: 2026-12-03
- **Source**: origin/main ([124717430b], [#927])
- **Target**: [inkless-4.4]
- **Base**: `origin/inkless-4.4` at [b99131b498], the upstream 4.4.0 merge ([#920]). The branch has no Inkless tag yet.
- **Status**: complete, for [inkless-release-0.53], the first release of the 4.4 line

---

## Commits to cherry-pick

[inkless-4.4] holds every `main` commit up to [#922]. The following table lists the `main` commits after it.

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [3115387873] | [#911] | `fix(inkless:consolidation): skip the diskless supplement when the local read ends mid-batch [KC-876]` | Applied |
| 2 | [80fcbadff9] | [#921] | `fix(inkless:test): eliminate KRaft topic metadata propagation races in integration tests` | Applied |
| 3 | [f9ebbbbd4e] | [#910] | `feat(inkless:control-plane): add standby circuit breaker with primary fallback [KC-858]` | Applied |
| 4 | [f59eee6e1a] | [#923] | `ci(inkless): fix Gradle caching, add PR cancellation, and shard tests` | Applied |
| 5 | [c8ab585a31] | [#924] | `test(inkless): speed up Postgres test setup and cluster test poll intervals` | Applied |
| 6 | [8f7e180196] | [#928] | `fix(inkless:docker): bump the tiered-storage plugin to 1.2.1 in images` | Applied |
| 7 | [84554137b1] | [#916] | `fix(inkless:switch): keep DeleteRecords below the log start from regressing EARLIEST [KC-879]` | Applied |
| 8 | [1f3e0adca0] | [#926] | `ci(inkless): tighten upstream CI triggers and build edge tarball once` | Applied |
| 9 | [5fe376a932] | [#917] | `fix(inkless:test): query topic state from a controller host in switch tests` | Applied |
| 10 | [6969213574] | [#933] | `fix(inkless:ci): limit main cache writers and run validate in parallel with tests` | Applied |
| 11 | [124717430b] | [#927] | `fix(inkless:switch): advance the leader's local log start past the seal on DeleteRecords [KC-880]` | Applied |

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

- Onboard the branch in the release run with `extra_branches=inkless-4.4`. Later releases discover it from the [inkless-4.4.0-0.53] tag.

[inkless-4.4]: https://github.com/aiven/inkless/tree/inkless-4.4
[124717430b]: https://github.com/aiven/inkless/commit/124717430b44db37993bc4058d8d63c497ea1f81
[#927]: https://github.com/aiven/inkless/pull/927
[b99131b498]: https://github.com/aiven/inkless/commit/b99131b498756a06a9bede05e5187362f8a583ae
[#920]: https://github.com/aiven/inkless/pull/920
[inkless-release-0.53]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.53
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
[inkless-4.4.0-0.53]: https://github.com/aiven/inkless/tree/inkless-4.4.0-0.53
