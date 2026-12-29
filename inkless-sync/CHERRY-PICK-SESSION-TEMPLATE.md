# Cherry-pick Session: [BRANCH]

## Session Info
- **Date**: [YYYY-MM-DD]
- **Source**: origin/main
- **Target**: [inkless-X.Y]
- **Base**: [tag or commit hash, as a link] ([base description, such as "Merge tag '4.0.2' into inkless-4.0"])
- **Status**: [In Progress | Blocked | Complete]

---

## Commits to Cherry-pick

List commits in main branch order (oldest first). Exclude commits not applicable to the release branch (e.g., version bumps).

In the `Hash` column, record the hash of the commit on `main`, as `branch-consistency.sh --missing` prints it. Don't record the hash of the cherry-pick on the release branch: `git cherry-pick` creates a new hash, and a rebase of the release-prep branch changes it again.

Link each hash and PR number, as in the example row. Define the links at the end of the file.

| # | Hash | PR | Subject | Status |
|---|------|-----|---------|--------|
| 1 | [abcdef1234] | [#NNN] | | Pending |

---

## Conflict Resolution Log

Document every conflict resolution. This is critical for reproducibility and future reference.

### Template per commit:

```
### #NNN - [commit subject]

**File**: `path/to/file`
- **Conflict**: [describe what conflicted]
- **Resolution**: [what was done]
- **Reason**: [why this resolution is correct for the release branch]
```

---

## Compilation Errors

Track compilation errors found after cherry-picks and their fixes.

| # | File:Line | Error | Cherry-pick | Fix | Status |
|---|-----------|-------|-------------|-----|--------|
| | | | #NNN | | |

---

## Verification

### Build
```bash
make build
```
- [ ] Build passes

### Tests
```bash
make test
```
- [ ] Tests pass

### Checklist
- [ ] All cherry-picks applied
- [ ] All conflicts documented
- [ ] Compilation verified after each cherry-pick
- [ ] Full build passes
- [ ] Full tests pass

---

## Summary

### Results
| Result | Count |
|--------|-------|
| Successfully cherry-picked | |
| Cherry-picked with conflicts | |
| Skipped (not applicable) | |
| Failed | |

### Key Conflict Patterns

Document recurring patterns for future sessions:

| Pattern | Files | Resolution |
|---------|-------|------------|
| TopicPartition vs TopicIdPartition | produce path files | Keep release branch type, use TopicIdEnricher |
| Missing feature (e.g., share coordinator) | BrokerMetadataPublisher, etc. | Skip feature blocks |
| Interface method replacement | MetadataView.java, etc. | Keep existing + add new |
| Pool.forEach vs foreachEntry | ReplicaManager.scala | Use `foreachEntry` on 4.0 |
| Readable vs ByteBuffer (parse methods) | AbstractRequest, AbstractResponse | Use ByteBuffer + ByteBufferAccessor |
| createTestTopic missing Uuid param | ReplicationControlManagerTest | Add Uuid.randomUuid() as first arg |
| Enum expansion (ApiKeys, etc.) | ApiKeys.java, AbstractRequest/Response | Add only inkless entry, skip main-only features |
| Cross-module dependency | ConfigurationControlManager | Inline constants from inaccessible modules |
| Java records not available | ReplicationControlManager | Use static final class instead |
| PartitionListener package | InitDisklessLogManager | Use kafka.cluster on 4.0 |

### Deferred Commits

Commits that could not be cherry-picked and the reason:

| PR | Reason | Blocked By |
|----|--------|------------|
| | | |

---

## Notes
[Any additional observations or learnings from this session]

<!--
Reference links: link commit hashes, PR numbers, tags, commit ranges, release
branches, KIPs, upstream Jira issues, and repository files with reference-style
links, and put the definitions here at the end of the file. Leave internal Jira
keys (KC-) as plain text. Write file paths relative to inkless-sync/sessions/,
where the session file is archived. For the formats, see "Reference links" in
AGENTS.md. For example:

[#NNN]: https://github.com/aiven/inkless/pull/NNN
[abcdef1234]: https://github.com/aiven/inkless/commit/<full 40-character hash>
[`gradle.properties`]: ../../gradle.properties
-->
