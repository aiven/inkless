# Release sync of `inkless-4.4` to 4.4.0

## Session info
- **Date**: 2026-12-01
- **Release branch**: `inkless-4.4`, created from `main` at `149e3e1c7d` with `create-release-branch.sh 4.4`, then moved to `main` at `c730503370` (#922)
- **Working branch**: `inkless-4.4-sync-4.4.0`
- **Target tag**: `4.4.0` (`1156b2752a`)
- **Commits to merge**: 127
- **Status**: complete. The CI `check` task and the CI JUnit chain pass.

## Discovery

`main` reached `4.4.0-inkless-SNAPSHOT` through the 4.4 cut sync (#897, session log `SESSION-2026-11-23.md`). So `inkless-4.4` starts at the trunk commit where `apache/4.4` branched off, `3afec2a52d`, plus the inkless commits on `main`.

`release-sync.sh inkless-4.4 --list-tags` lists 4.4.0 as the current base, because it reads the base from the `4.4.0-inkless-SNAPSHOT` version string. The 4.4.0 tag is 127 commits ahead of the branch: the fixes that `apache/4.4` picked up after the cut, and the version bump to 4.4.0.

The script asks `Proceed with sync? [y/N]` before it merges. Without a terminal it exits with status 1 and no merge. Pass `--yes` for a non-interactive run.

## Conflict summary

| Category | Count | Files |
|----------|-------|-------|
| Version files | 7 | `gradle.properties`, `tests/kafkatest/__init__.py`, `tests/kafkatest/version.py`, the three `streams/quickstart` POM files |
| Build and CI config | 2 | `.github/workflows/ci.yml`, `checkstyle/suppressions.xml` |
| Test files | 2 | `DynamicBrokerConfigTest`, `RemoteLogManagerTest` |

## Conflict resolution

| File | Resolution |
|------|------------|
| `gradle.properties` | `version=4.4.0-inkless`. Kept the inkless note on the version files. |
| `tests/kafkatest/__init__.py` | `__version__ = '4.4.0+inkless'` |
| `tests/kafkatest/version.py` | `DEV_VERSION = KafkaVersion("4.4.0-inkless")` |
| `streams/quickstart/pom.xml`, `streams/quickstart/java/pom.xml`, `archetype-resources/pom.xml` | `4.4.0-inkless` |
| `committer-tools/kafka-merge-pr.py` | Merged without a conflict and already has `4.4.0-inkless`. |
| `.github/workflows/ci.yml` | Kept the inkless branch triggers, as the 4.4 cut sync did. |
| `checkstyle/suppressions.xml` | Combined both `MethodLength` suppressions: `(RemoteLogManagerConfig\|RemoteLogManager\|UnifiedLog).java` |
| `server/.../DynamicBrokerConfigTest.java` | Kept the inkless `testInklessControlPlaneConnectionStringsAreDynamicAndClusterWide` and upstream's new `testValidateConfigTypesResolvesConfigProviders`. |
| `storage/.../RemoteLogManagerTest.java` | Kept both new imports: `TopicConfig` from upstream and `OffsetOutOfRangeException` from inkless. |

## Verification

These checks ran locally on Java 17 against the first merge commit. After the rebuild on the current `main`, `verifyVersionConsistency`, `AppInfoParserTest` (5 tests), and the `clients` checkstyle and spotless checks pass again on the new merge.

- [x] `./gradlew verifyVersionConsistency`
- [x] The CI `check` task: `./gradlew check -x test -x generateJooqClasses` across all modules.
- [x] The CI jOOQ and docs steps: `generateJooqClasses` on JDK 25, then `make docs` on JDK 17, leave the tree clean.
- [x] The CI JUnit chain from `inkless.yml`, which covers `make test`, passes with no failures:
  - `storage:inkless`: 1490 unit and 38 integration tests
  - `core`: the inkless and diskless tests, plus the upstream suites that inkless edits (1117 tests in the last run)
  - `metadata`: 891 tests (2 skipped)
  - `clients`: 52 tests
- [x] The upstream test classes with conflicts pass: `RemoteLogManagerTest` (130 tests) and `DynamicBrokerConfigTest` in `server`, with `RequestConvertToJsonTest` (7 tests together).

## Rebuild on the current `main`

The upstream `CI` workflow on #920 failed `AppInfoParserTest.testInklessTagDefaultsToUnknownAndSuppressesSuffix` on Java 17 and Java 25. `main` had the same failure since the 4.4 cut sync (#897): the 4.4 merge puts the generated `kafka-version.properties` on the test classpath, so the inkless tag is the `git describe` output of the build. #922 fixes the test on `main`.

Instead of a cherry-pick, `inkless-4.4` moved to `main` at `c730503370`, which adds #919, #918, and #922. The working branch then started again from `inkless-4.4` and merged 4.4.0 a second time. The merge has the same 11 conflicted files. None of the new `main` commits change them. The first merge's resolutions apply unchanged. Against the first merge, the new tree differs only by the changes of the three `main` commits.

Inkless CI doesn't run `AppInfoParserTest`. The CI JUnit chain in the verification section doesn't cover it either. Only the upstream `CI` workflow runs the whole test suite.

## Summary

### Merge commit
```
761f72e7a9 Merge upstream 4.4.0 into inkless-4.4-sync-4.4.0
```

### Release

This sync creates the first `inkless-4.4` release base. The next Inkless release adds the branch:

- [ ] Land this PR into `inkless-4.4` with **Create a merge commit**.
- [ ] Backport the inkless commits that reach `main` after the branch point: `branch-consistency.sh inkless-4.4 --missing`.
- [ ] Run the `Inkless Release` workflow with `extra_branches=inkless-4.4`. Later releases discover the branch from their tags.
- [ ] Add 4.4 to the active branches in `docs/inkless/RELEASES.md`.
