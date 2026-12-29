# Cherry-pick Session: [inkless-4.3]

## Session Info
- **Date**: 2026-09-09
- **Source**: origin/main ([72e432f6fb], [#789])
- **Target**: [inkless-4.3]
- **Base**: [b5f361ab7f] (fix(inkless:ci): tolerate non-identifier parameterized test names in junit.py, on top of [#779] upstream 4.3.1 merge)
- **Status**: Complete

---

## Commits to Cherry-pick

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [58aed69133] | [#778] | fix(inkless:storage): report an oversized fetch as a storage failure [KC-481] | Applied clean |
| 2 | [ea1dc9b0ed] | [#702] | docs(inkless:consolidation): Diskless Consolidation documentation | Applied clean |
| 3 | [3a00358ce4] | [#781] | fix(inkless:gcs): narrow fetch length before opening the reader | Applied clean |
| 4 | [a6716f7037] | [#782] | feat(inkless:delete): soft-delete diskless topics and purge in the background [KC-349] | Applied clean |
| 5 | [6c57f5aadf] | [#785] | test(inkless:consolidation): tolerate re-delivery in the consume check | Applied clean |
| 6 | [f7e7412d14] | [#783] | feat(inkless:storage): bound and shorten the GCS upload path | Applied clean |
| 7 | [94fe3a0a02] | [#788] | fix(inkless:ci): update Inkless CI workflow and JUnit catalog parsing | Applied clean |
| 8 | [5fa6669803] | [#784] | feat(inkless:consume): measure the fetch data phase and its queueing [KC-446] | Applied clean |
| 9 | [470d46973e] | [#794] | fix(inkless:release): exclude sync-tooling commits from the branch-consistency gate | Applied |
| 10 | [095cf08133] | [#787] | refactor(inkless:consume): drop four never-recorded fetch metrics | Applied |
| 11 | [5693b9d4a2] | [#792] | fix(inkless:delete): do not sleep inside the topic purger tick [KC-349] | Applied |
| 12 | [8d97bb4235] | [#793] | fix(inkless:ci): copy integrationTest JUnit XML into build/junit-xml | Applied |
| 13 | [62e4c51047] | [#791] | feat(inkless:storage): default S3 API call timeouts to 2s and 1s | Applied |
| 14 | [72e432f6fb] | [#789] | fix(inkless:storage): count retried GCS error responses | Applied |

Excluded by the gate (sync tooling, not applicable): [#780] docs(inkless:sync).

---

## Conflict Resolution Log

None. All 8 commits applied clean; junit.py converged to main's content (4.3 already carried [b5f361ab7f]).

---

## Compilation Errors

| # | File:Line | Error | Cherry-pick | Fix | Status |
|---|-----------|-------|-------------|-----|--------|

---

## Verification

- [x] make build (BUILD SUCCESSFUL)
- [x] make test (all three gradle invocations BUILD SUCCESSFUL, no failed tests)
- [x] branch-consistency.sh --check against the local head: 0 actionable missing
- [x] [#794], [#787], [#792], [#793], [#791], [#789] applied clean after the first push; compile of storage:inkless and core main+test, then the tests these commits touch (TopicPurgerMockedTest, MetricCollectorTest, S3ClientBuilderTest, S3StorageConfigTest, GcsErrorHandlingTest, S3ErrorMetricsTest, InklessDisklessTopicDeleteTest): all passed.

[inkless-4.3]: https://github.com/aiven/inkless/tree/inkless-4.3
[72e432f6fb]: https://github.com/aiven/inkless/commit/72e432f6fbb3e76b4741c9633253341029ce0496
[#789]: https://github.com/aiven/inkless/pull/789
[b5f361ab7f]: https://github.com/aiven/inkless/commit/b5f361ab7f55c88dcc046d34e16276a9aa0cebff
[#779]: https://github.com/aiven/inkless/pull/779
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
[#780]: https://github.com/aiven/inkless/pull/780
