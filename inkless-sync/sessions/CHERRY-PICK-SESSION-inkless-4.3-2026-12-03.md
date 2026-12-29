# Cherry-pick session: `inkless-4.3`

## Session info
- **Date**: 2026-12-03
- **Source**: origin/main ([124717430b], [#927])
- **Target**: [inkless-4.3]
- **Base**: [inkless-4.3.2-0.52]
- **Status**: complete, for [inkless-release-0.53]

---

## Commits to cherry-pick

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [7f5b4b311f] | [#882] | `feat(inkless:switch): elect a chosen replica in phase 1 of the classic-to-diskless switch [KC-717]` | Applied |
| 2 | [15c50d5304] | [#889] | `docs(inkless:switch): document how to move local logs past the old seal after lower-seal [KC-837]` | Applied |
| 3 | [2929e6794c] | [#885] | `test(inkless:switch): hold each switch step before injecting faults [KC-838]` | Applied |
| 4 | [b76e2f8459] | [#895] | `test(inkless:control-plane): wait for topic metadata before describing it [KC-855]` | Applied |
| 5 | [37a24af147] | [#894] | `fix(inkless:ci): skip push runs on release-prep branches` | Applied |
| 6 | [92381fb425] | [#896] | `fix(inkless:switch): stamp the diskless leader epoch on consumer fetches of a switched partition [KC-852]` | Applied |
| 7 | [241ca2b24b] | [#899] | `fix(inkless:controller): reject a topic type flag that isn't true or false` | Applied |
| 8 | [3e6930df46] | [#901] | `fix(inkless:switch): don't answer a classic epoch from a log that ends below the seal [KC-866]` | Applied |
| 9 | [33baf7690a] | [#904] | `fix(inkless:switch): answer OffsetsForLeaderEpoch on in-sync followers while the switch is pending [KC-870]` | Applied |
| 10 | [72e42cd527] | [#898] | `fix(inkless:metadata): prefer controller leader for managed replicas [KC-869]` | Applied |
| 11 | [55409b00a6] | [#900] | `fix(inkless:switch): return a diskless leader epoch with a diskless offset in ListOffsets [KC-865]` | Applied |
| 12 | [b3a0562bea] | [#903] | `fix(inkless:switch): reject DeleteRecords while the switch is pending or in phase 1 [KC-867]` | Applied |
| 13 | [0ab94153e5] | [#907] | `fix(inkless:consolidation): don't supplement an empty local read of a consolidating partition [KC-848]` | Applied |
| 14 | [f9fbc1c563] | [#909] | `chore(ci): skip CI Complete and Pull Request Reviewed outside apache/kafka` | Applied |
| 15 | [a37422bef6] | [#887] | `fix(inkless:test): load inkless_produce_consume_test without the Antithesis SDK` | Applied |
| 16 | [3c784a528a] | [#905] | `fix(inkless:switch): rebuild a follower below the seal when the leader's local log starts past it [KC-872]` | Applied |
| 17 | [ac46047401] | [#908] | `fix(inkless:switch): skip partitions in phase 1 in the consolidated log pruner [KC-878]` | Applied |
| 18 | [c01b3f94d4] | [#913] | `ci: add Dependabot for the inkless module dependencies` | Applied |
| 19 | [9a4923ffc6] | [#906] | `fix(inkless:control-plane): guard against stale PostgreSQL standby reads [KC-859]` | Applied |
| 20 | [149e3e1c7d] | [#915] | `fix(inkless:s3): switch default S3 retry mode to standard and record call-level timeouts [KC-874]` | Applied |
| 21 | [7616ca36ed] | [#918] | `chore(inkless:ci): add a single result job for branch rules` | Applied |
| 22 | [c730503370] | [#922] | `fix(inkless:test): test the inkless tag suffix without the baked version file` | Applied |
| 23 | [3115387873] | [#911] | `fix(inkless:consolidation): skip the diskless supplement when the local read ends mid-batch [KC-876]` | Applied |
| 24 | [80fcbadff9] | [#921] | `fix(inkless:test): eliminate KRaft topic metadata propagation races in integration tests` | Applied |
| 25 | [f9ebbbbd4e] | [#910] | `feat(inkless:control-plane): add standby circuit breaker with primary fallback [KC-858]` | Applied |
| 26 | [f59eee6e1a] | [#923] | `ci(inkless): fix Gradle caching, add PR cancellation, and shard tests` | Applied |
| 27 | [c8ab585a31] | [#924] | `test(inkless): speed up Postgres test setup and cluster test poll intervals` | Applied |
| 28 | [8f7e180196] | [#928] | `fix(inkless:docker): bump the tiered-storage plugin to 1.2.1 in images` | Applied |
| 29 | [84554137b1] | [#916] | `fix(inkless:switch): keep DeleteRecords below the log start from regressing EARLIEST [KC-879]` | Applied |
| 30 | [1f3e0adca0] | [#926] | `ci(inkless): tighten upstream CI triggers and build edge tarball once` | Applied |
| 31 | [5fe376a932] | [#917] | `fix(inkless:test): query topic state from a controller host in switch tests` | Applied |
| 32 | [6969213574] | [#933] | `fix(inkless:ci): limit main cache writers and run validate in parallel with tests` | Applied |
| 33 | [124717430b] | [#927] | `fix(inkless:switch): advance the leader's local log start past the seal on DeleteRecords [KC-880]` | Applied |

Every commit applied without a conflict. [`branch-consistency.sh`] skips [#919] (`fix(inkless:sync)`) as sync tooling, so the branch doesn't need it.

---

## Conflict resolution log

None.

---

## Compilation errors

| # | File | Error | Cherry-pick | Fix | Status |
|---|------|-------|-------------|-----|--------|
| 1 | `metadata/.../ConfigurationControlManagerTest.java` | `incrementalAlterConfig` and `legacyAlterConfigs` need a `forwarded` argument | [#899] | pass `false` | Fixed |
| 2 | `metadata/.../ReplicationControlManagerInklessTest.java` | `incrementalAlterConfigs` and `legacyAlterConfigs` need a `forwarded` argument | [#899] | pass `false` | Fixed |
| 3 | `core/.../consolidation/ConsolidationFetcherThreadTest.scala` | `LogConfig` not found | [#927] | add `LogConfig` to the `storage.internals.log` import | Fixed |

All fixes are in one sync(compile) commit.

## Build notes

After these picks, `kafka.server.ReplicaManager` on 4.3 is too big for SpotBugs, and `:core:spotbugsMain` fails with `SKIPPED_CLASS_TOO_BIG`. The sync(compile) commit adds the exclude filter entry that [inkless-4.1] has had since 0.51, for that pattern on `ReplicaManager` only. `:core:spotbugsMain` passes with it.

## Test notes

These suites pass with no failures:

- `:storage:inkless:test`: 1504 tests.
- `:metadata:test` for `ConfigurationControlManagerTest`, `ReplicationControlManagerInklessTest`, `TopicImageNodeTest`, and `PartitionRegistrationTest`: 347 tests.
- `:core:test` for the Inkless cluster tests that the picks change, `io.aiven.inkless.consolidation.*`, `DelayedFetchTest`, `DisklessFetchOffsetRouterTest`, `DynamicConfigChangeTest`, `InklessControlPlaneConnectionStringValidatorTest`, and `ReplicaManagerInklessTest`: 663 tests.
- `:clients:test` for `AppInfoParserTest` and `:tools:test` for `TopicSwitchCommandTest`: 30 tests.

Checkstyle passes for `storage:inkless`, `core`, and `metadata`. SpotBugs passes for `storage:inkless` and `core`.

---

## CI follow-up

- [ca375e2131] (`fix(inkless:build): skip jOOQ generation in make docs`) reached `main` inside the upstream sync merge [#897], so [`branch-consistency.sh`] doesn't list it. Without it, the `make docs` step of `Compile and Check Java` regenerates the jOOQ sources under JDK 17. JDK 17 drops the `this-escape` suppression, and the job fails on the dirty tree. The commit applies cleanly after the 33 picks. With it, `make docs` under JDK 17 leaves the tree clean.
- The first push of the `sync(compile)` commit contained jOOQ sources that a JDK 17 build had regenerated without the `this-escape` suppression. `Verify JOOQ classes` failed, and so did the Java 25 jobs, which compile with `-Werror`. The amended commit leaves the jOOQ sources as committed, apart from the schema version bump from [#916].

[inkless-4.3]: https://github.com/aiven/inkless/tree/inkless-4.3
[124717430b]: https://github.com/aiven/inkless/commit/124717430b44db37993bc4058d8d63c497ea1f81
[#927]: https://github.com/aiven/inkless/pull/927
[inkless-4.3.2-0.52]: https://github.com/aiven/inkless/tree/inkless-4.3.2-0.52
[inkless-release-0.53]: https://github.com/aiven/inkless/releases/tag/inkless-release-0.53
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
[`branch-consistency.sh`]: ../branch-consistency.sh
[#919]: https://github.com/aiven/inkless/pull/919
[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[ca375e2131]: https://github.com/aiven/inkless/commit/ca375e2131371f1995facedfb379342cb0ac212d
[#897]: https://github.com/aiven/inkless/pull/897
