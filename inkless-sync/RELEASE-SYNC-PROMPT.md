# Release Sync AI Prompt

Use this prompt with Claude Code to sync an inkless release branch with upstream Apache Kafka releases.

## Quick Start

Copy and paste this prompt to start a release sync session:

---

**PROMPT:**

````
I need to sync the inkless release branch with an upstream Apache Kafka release.

## Context
- Release branch: inkless-4.0 (or inkless-4.1, etc.)
- Target: Sync to latest upstream release tag (e.g., 4.0.1, 4.0.2)

## Steps

1. **Discovery**: Run `./inkless-sync/release-sync.sh inkless-4.0 --list-tags` to see available upstream tags

2. **Create worktree**: Create a dedicated worktree for this sync:
   ```bash
   git worktree add ../inkless-sync-4.0.1 -b inkless-4.0-sync-4.0.1 origin/inkless-4.0
   ```

3. **Copy scripts**: Copy sync scripts to worktree:
   ```bash
   cp -r inkless-sync ../inkless-sync-4.0.1/
   ```

4. **Dry run**: Preview conflicts:
   ```bash
   cd ../inkless-sync-4.0.1
   ./inkless-sync/release-sync.sh inkless-4.0 --to-tag 4.0.1 --branch inkless-4.0-sync-4.0.1 --dry-run
   ```

5. **Execute sync**: Run the actual sync:
   ```bash
   ./inkless-sync/release-sync.sh inkless-4.0 --to-tag 4.0.1 --branch inkless-4.0-sync-4.0.1
   ```

6. **Resolve conflicts**: When conflicts occur, resolve them following these patterns:
   - **Version files**: Use `{upstream_version}-inkless` pattern (e.g., `4.0.1-inkless`)
   - **gradle/dependencies.gradle**: Add upstream new deps, verify inkless deps are actually used
   - **streams/quickstart POMs**: Keep upstream version (no `inkless` suffix)
   - **Test files**: Accept upstream changes, keep inkless-specific code
   - **.gitignore**: Keep both inkless and upstream entries

7. **Create session file**: Copy template and track progress:
   ```bash
   mkdir -p .inkless-sync
   cp inkless-sync/RELEASE-SYNC-SESSION-TEMPLATE.md .inkless-sync/RELEASE-SESSION-{branch}-{date}.md
   ```

8. **Verify build**:
   ```bash
   make build
   make test
   ```

9. **Archive session**: A session file needs reference-style links for its commit hashes, PR numbers, tags, release branches, and repository files before you archive it, as "Reference links" in AGENTS.md describes. Then move the session file to committed history:
   ```bash
   mv .inkless-sync/RELEASE-SESSION-*.md inkless-sync/sessions/
   ```

10. **Push**: When verified, push the sync branch for PR review.

11. **Land**: After CI and approval, tell me to choose **Create a merge commit**, then report the tag command from "Land the sync" in `inkless-sync/RELEASE-SYNC-GUIDE.md`. Do not merge the PR or push the tag.

Please help me execute this release sync process.
````

---

## Conflict Resolution Patterns

### Version Files

Files that need `inkless` suffix:
- [`gradle.properties`] → `version=4.0.1-inkless`
- [`tests/kafkatest/__init__.py`] → `__version__ = '4.0.1+inkless'` (PEP 440 local version label)
- [`tests/kafkatest/version.py`] → `DEV_VERSION = KafkaVersion("4.0.1-inkless")` (must match [`gradle.properties`] exactly; verified by the `:verifyVersionConsistency` Gradle task)
- `docs/js/templateData.js` → `"fullDotVersion": "4.0.1-inkless"`
- [`committer-tools/kafka-merge-pr.py`] → `DEFAULT_FIX_VERSION = "4.0.1-inkless"`

### POM files (use the `-inkless` version)

These files must match [`gradle.properties`] exactly (`:verifyVersionConsistency` enforces this):
- [`streams/quickstart/pom.xml`]
- [`streams/quickstart/java/pom.xml`]
- [`streams/quickstart/java/src/main/resources/archetype-resources/pom.xml`]

### Dependencies

In [`gradle/dependencies.gradle`]:
- Add new upstream dependencies
- Verify inkless-specific dependencies are actually used (search for imports)
- Remove unused dependencies that upstream removed

### Import Organization

Scala/Java files may have import reorganization conflicts:
- Accept upstream import ordering
- Remove duplicate imports after merge

## Session File Template

Use the template at [`inkless-sync/RELEASE-SYNC-SESSION-TEMPLATE.md`]:

```bash
mkdir -p .inkless-sync
cp inkless-sync/RELEASE-SYNC-SESSION-TEMPLATE.md .inkless-sync/RELEASE-SESSION-inkless-4.0-$(date +%Y-%m-%d).md
```

The template includes sections for:
- Session info (branch, target, status)
- Conflict summary and resolution tracking
- Version file resolutions
- Build verification checklist

## Verification

After merge, run:

```bash
# Build core inkless components
make build

# Run inkless tests
make test
```

Expected: All builds and tests pass.

## After the merge

If the branch has no new Inkless commits, release the sync under the current Inkless version. Follow [Release the sync under the current Inkless version](RELEASE-SYNC-GUIDE.md#release-the-sync-under-the-current-inkless-version). Don't push the tag or run the release workflow without the user's approval.

## Common Issues

### Tag not found
```bash
git fetch apache --tags
```

### Merge conflicts in test files
Usually import reorganization - accept upstream, remove duplicates.

### Build fails after merge
Check for:
- Missing dependencies (add to gradle/dependencies.gradle)
- API changes (may need inkless-specific fixes)

[`gradle.properties`]: ../gradle.properties
[`tests/kafkatest/__init__.py`]: ../tests/kafkatest/__init__.py
[`tests/kafkatest/version.py`]: ../tests/kafkatest/version.py
[`committer-tools/kafka-merge-pr.py`]: ../committer-tools/kafka-merge-pr.py
[`streams/quickstart/pom.xml`]: ../streams/quickstart/pom.xml
[`streams/quickstart/java/pom.xml`]: ../streams/quickstart/java/pom.xml
[`streams/quickstart/java/src/main/resources/archetype-resources/pom.xml`]: ../streams/quickstart/java/src/main/resources/archetype-resources/pom.xml
[`gradle/dependencies.gradle`]: ../gradle/dependencies.gradle
[`inkless-sync/RELEASE-SYNC-SESSION-TEMPLATE.md`]: RELEASE-SYNC-SESSION-TEMPLATE.md
