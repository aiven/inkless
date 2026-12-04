# Inkless Release Artifacts

Inkless is distributed as both Docker images and binary distributions.

## Docker Images

**Registry:** `ghcr.io/aiven/inkless`

### Available Tags

#### Stable Tags

| Tag             | Description                                           | When to use |
|-----------------|-------------------------------------------------------|-------------|
| `latest`        | Latest stable Inkless release                         | Production, getting started |
| `X.Y`           | Specific Inkless version (e.g., `0.33`)               | Pin to Inkless version |
| `A.B.C-X.Y`     | Kafka version + Inkless version (e.g., `4.1.0-0.33`)  | Pin to exact versions |
| `A.B-latest`    | Highest patch for a Kafka minor (e.g., `4.1-latest`)  | Track Kafka minor updates |

#### Development Tags

| Tag             | Description                                           | When to use |
|-----------------|-------------------------------------------------------|-------------|
| `edge`          | Latest development build from `main`                  | Testing latest features |
| `edge-<sha>`    | Build for a specific commit (e.g., `edge-abc1234`)    | Debugging, reproducibility |

Development tags are built automatically on every push to the `main` branch. These are unstable and not recommended for production use.

### Pulling Images

```bash
# Latest stable release
docker pull ghcr.io/aiven/inkless:latest

# Specific Inkless version
docker pull ghcr.io/aiven/inkless:0.33

# Specific Kafka + Inkless version
docker pull ghcr.io/aiven/inkless:4.1.0-0.33

# Latest for Kafka 4.1.x
docker pull ghcr.io/aiven/inkless:4.1-latest

# Development build (unstable)
docker pull ghcr.io/aiven/inkless:edge
```

### Platforms

Images are available for:
- `linux/amd64`
- `linux/arm64`

Docker automatically pulls the correct image for your platform.

## Binary Distributions

Binary distributions are available as `.tgz` files attached to [GitHub Releases](https://github.com/aiven/inkless/releases).

### Naming Convention

Binary names follow the Gradle build output:

```
kafka_2.13-<kafka-version>-inkless.tgz
```

Examples:
- `kafka_2.13-4.0.0-inkless.tgz`
- `kafka_2.13-4.1.0-inkless.tgz`

### Downloading

> **Note:** The examples below use Inkless 0.33 with Kafka 4.1.1. Check the [Releases page](https://github.com/aiven/inkless/releases) for available versions.

```bash
# Download a specific Kafka version using GitHub CLI
gh release download inkless-release-0.33 --repo aiven/inkless --pattern "*4.1.1*"

# Download a specific Kafka version using curl
curl -LO https://github.com/aiven/inkless/releases/download/inkless-release-0.33/kafka_2.13-4.1.1-inkless.tgz

# Download all Kafka versions for an Inkless release
gh release download inkless-release-0.33 --repo aiven/inkless --pattern "*.tgz"
```

## Release Branches

### Active

These branches receive new Inkless releases. When a release is cut, all of them are updated
with the same Inkless version number.

A Kafka patch version update doesn't need a new Inkless release. Tag the synced branch with the
current Inkless version and add the tag to the published release. See
[Adding an upstream sync to a release](#adding-an-upstream-sync-to-a-release).

| Kafka version | Branch        |
|---------------|---------------|
| 4.4           | [inkless-4.4] |
| 4.3           | [inkless-4.3] |
| 4.2           | [inkless-4.2] |
| 4.1           | [inkless-4.1] |

### Inactive (no longer updated)

| Kafka version | Branch        | Last release         |
|---------------|---------------|----------------------|
| 4.0           | [inkless-4.0] | [inkless-4.0.2-0.37] |

If a commit cannot be cleanly backported across active branches, they may diverge by one
version increment (see [Versioning Strategy](VERSIONING-STRATEGY.md)).

## Cutting a Release

The release process is fully automated via GitHub Actions once the release branches are ready.

### Prerequisites

- All target inkless commits are merged to `main`.
- Active release branches (`inkless-4.1`, `inkless-4.2`, ...) have been updated with those
  commits via the cherry-pick sync process (see [`inkless-sync/CHERRY-PICK-SYNC-GUIDE.md`]).
- Branches have been pushed to `origin`.

### Trigger the release

Go to **GitHub Actions → Inkless Release → Run workflow** and fill in:

| Input | Description | Default |
|---|---|---|
| `inkless_version` | Version to release (e.g. `0.44`) | Auto-increments from latest tag |
| `main_commit` | Commit on `main` to release | `main` HEAD |
| `extra_branches` | Space-separated branches to add (e.g. `inkless-4.3`) | Empty — use for new branches only |
| `resume` | Finish a release whose tags already exist but was never published. Skips tagging, re-runs build+publish. Requires `inkless_version`. | `false` |

The workflow then:

1. **Resolves** the version and discovers active branches from the previous release's tags
   (from the target version's own tags when resuming)
2. **Validates** each branch — asserts every actionable inkless commit is present (by PR
   number, via `branch-consistency.sh --check`; cherry-picked commits have different SHAs
   than main, so presence is matched by PR, not by SHA ancestry). **Skipped when `resume=true`**
   (the tags were already validated when first cut, and branches may have moved on since).
3. **Creates and pushes tags** — `inkless-release-<N>` on main and `inkless-<kafka-version>-<N>` on each branch (**skipped when `resume=true`**)
4. **Builds** Docker images (amd64 + arm64) and binary distributions for each Kafka version in parallel
5. **Finalizes** — creates the GitHub Release, attaches all artifacts, publishes `latest` and `X.Y-latest` Docker aliases

If validation fails (a branch is missing commits), the workflow aborts before touching any tags. Fix the
branch with cherry-pick sync and re-trigger.

**Resuming a partial release:** if a run created the tags but never published the GitHub Release
(e.g. it failed after step 3), re-run with the same `inkless_version` and `resume=true`. It skips
validation and tag creation, and re-runs build + finalize. Do not delete tags or bump the version.

### Adding an upstream sync to a release

If a release branch changes only by an upstream Kafka patch sync, keep the Inkless version.
Don't cut a new one.

1. Merge the sync PR into the release branch.
2. Tag the merge commit as `inkless-<kafka-version>-<inkless-version>` and push the tag. The
   tag push builds the Docker image for that Kafka version.
3. Run **Inkless Release** with the same `inkless_version` and `resume=true`. The workflow builds
   the highest patch tag for each branch. Then it regenerates the release notes, which list every tag of the version, and uploads the binary.

The [`CHANGELOG.md`] heading keeps the old Kafka version. The next release entry lists the new one.

For the commands and the effects on the release assets, see
[Release the sync under the current Inkless version](../../inkless-sync/RELEASE-SYNC-GUIDE.md#release-the-sync-under-the-current-inkless-version).

### Break-glass: build and publish by hand

Only if the workflow is unavailable. This reproduces steps 4-5 using the same `make` targets the
workflow calls ([`inkless-publish.yml`]). Do it per **Kafka-base tag** (one per active branch), building
each architecture. `VERSION`/`DIST_VERSION` are derived from [`gradle.properties`] at the checked-out
tag, so no version override is needed. The image tag is `<kafka-version>-<increment>-<arch>`
(e.g. `4.1.2-0.45-amd64`) -- NOT `<increment>-<arch>`.

```bash
# Example for 0.45: tags inkless-4.1.2-0.45 and inkless-4.2.1-0.45.
# Run each from a checkout of that tag (a worktree is convenient).
export IMAGE=ghcr.io/aiven/inkless

for pair in "inkless-4.1.2-0.45 4.1.2" "inkless-4.2.1-0.45 4.2.1"; do
  set -- $pair; TAG="$1"; KVER="$2"; INC="0.45"
  git -C ../inkless-work checkout "$TAG"          # detached checkout at the kafka-base tag
  ( cd ../inkless-work && make build_release )    # VERSION comes from gradle.properties at the tag

  # Per-arch build + push (loads/pushes the arch-suffixed tag)
  for ARCH in amd64 arm64; do
    ( cd ../inkless-work && make docker_build \
        PLATFORM="linux/${ARCH}" \
        DOCKER_TAGS="${IMAGE}:${KVER}-${INC}-${ARCH}" \
        PUSH=true )
  done

  # Multi-arch manifest for the version tag (and the X.Y-latest alias for the highest patch)
  docker buildx imagetools create -t "${IMAGE}:${KVER}-${INC}" \
    "${IMAGE}:${KVER}-${INC}-amd64" "${IMAGE}:${KVER}-${INC}-arm64"
done
```

Attach the `.tgz` distributions and publish the Release as in the changelog section below
(the workflow's `finalize-release` normally does this). Prefer `resume=true` over this whenever
the workflow is available.

### Changelog and release notes

Every release increment gets an entry in [CHANGELOG.md](CHANGELOG.md) and a curated GitHub
release-notes summary. Both are generated from the commit history plus the auto-generated
[`configs.rst`]/[`metrics.rst`] diffs between the previous and new `inkless-release-*` tags, then curated
(metric deltas in particular need review -- see the changelog header for why).

The **curated summary is injected into the GitHub Release body automatically** by the release
workflow's `finalize-release` job (it runs the generator against the freshly created tag; if
generation fails it falls back to boilerplate notes). You do **not** need to paste it by hand,
and re-running publish reproduces the same notes rather than clobbering them.

The **detailed CHANGELOG.md entry is a manual commit to `main` via a normal PR** (there is no
automation and no auto-PR). Because it is diffed from the new `inkless-release-<N>` tag, it can
only be produced **after** the release workflow creates that tag -- in practice at the start of
the next increment's prep. Generate it and prepend to [`docs/inkless/CHANGELOG.md`]:

```bash
# Detailed CHANGELOG entry for inkless-release-<N> (prepend to CHANGELOG.md, then PR to main)
.ai-agents/skills/inkless-changelog/gen-changelog.py --version <N>

# Curated summary (same text the workflow injects) -- for preview/manual override
.ai-agents/skills/inkless-changelog/gen-changelog.py --version <N> --summary
```

### Onboarding a new release branch

When a new Kafka minor branch is ready (e.g. `inkless-4.3`), add it to the first release via the
`extra_branches` input. After that first release creates `inkless-4.3.X-<N>`, it will be auto-discovered
in future runs.

## Versioning

For details on how Inkless versions work, see [Versioning Strategy](VERSIONING-STRATEGY.md).

The increment number is carried only by tags, never by [`gradle.properties`], so a release involves
no per-branch version bump commit.

**Quick summary:**
- Same Inkless version (e.g., `0.33`) across Kafka versions = same Inkless features
- Higher Inkless version = newer features
- Choose Kafka version based on your compatibility needs

[`inkless-sync/CHERRY-PICK-SYNC-GUIDE.md`]: ../../inkless-sync/CHERRY-PICK-SYNC-GUIDE.md
[`CHANGELOG.md`]: CHANGELOG.md
[`inkless-publish.yml`]: ../../.github/workflows/inkless-publish.yml
[`gradle.properties`]: ../../gradle.properties
[`configs.rst`]: configs.rst
[`metrics.rst`]: metrics.rst
[`docs/inkless/CHANGELOG.md`]: CHANGELOG.md
[inkless-4.4]: https://github.com/aiven/inkless/tree/inkless-4.4
[inkless-4.3]: https://github.com/aiven/inkless/tree/inkless-4.3
[inkless-4.2]: https://github.com/aiven/inkless/tree/inkless-4.2
[inkless-4.1]: https://github.com/aiven/inkless/tree/inkless-4.1
[inkless-4.0]: https://github.com/aiven/inkless/tree/inkless-4.0
[inkless-4.0.2-0.37]: https://github.com/aiven/inkless/tree/inkless-4.0.2-0.37
