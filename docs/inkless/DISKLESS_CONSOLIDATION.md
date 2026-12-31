# Tiered storage consolidation

Tiered storage consolidation (TS consolidation) distills diskless Write-Ahead Log (WAL) segments into classic Kafka log segments and tiers them to remote storage. The result is a *consolidated diskless topic* (CDT): a topic that writes through the diskless fast path and reads like a tiered topic. The diskless WAL is a temporary buffer, not long-term storage.

Internally, **TS unification** is the umbrella for three features: [managed replicas](FEATURES.md#managed-replicas), the [classic-to-diskless switch](CLASSIC_TO_DISKLESS_SWITCH.md), and TS consolidation. This document is the consolidation piece.

A consolidated diskless topic has both `diskless.enable=true` and `remote.storage.enable=true`. Origin and consolidation are separate. A *born-diskless* topic is created with `diskless.enable=true` and consolidates when it also has `remote.storage.enable=true`, either at create time or when that flag is set later. A *born-classic* topic consolidates after the [classic-to-diskless switch](CLASSIC_TO_DISKLESS_SWITCH.md), which sets both flags atomically, so a switched topic is always consolidating.

You enable the feature with `diskless.remote.storage.consolidation.enable`, which defaults to `false`. That flag requires managed replicas and `remote.log.storage.system.enable=true`. The `diskless.allow.from.classic.enable` flag requires this flag. Consolidation is the planned default.

## Motivation

On a diskless topic, brokers create WAL files to store partition data and nothing more. Those files are write-optimized segments that pack data from many partitions. They are cheap to write. They are worse to read: the broker spends extra compute reassembling a continuous per-partition stream. Classic Kafka paths also expect Kafka log segments.

Rewriting WAL segments into the Kafka log format offloads the diskless coordinator, improves read performance, and keeps the log format Kafka already expects.

Consolidation bounds the diskless metadata that the PostgreSQL coordinator retains. This keeps coordinator resource use and retention cleanup predictable as retained history grows. Continuous background consolidation also reduces bursts of object-storage GET requests when consumers read older data, which stabilizes read latency and lets the cluster sustain lagging consumers more consistently.

## Migration paths

Migration between classic and diskless topics has several cases. This document covers TSU-1/2 and the transitive TSU-3/5 paths. The [classic-to-diskless switch](CLASSIC_TO_DISKLESS_SWITCH.md) and the upstream tiered-storage framework cover the other paths.

![Migration paths between classic, tiered, migrating, diskless, and consolidated diskless topics](img/consolidation/topic-transitions.png)

The paths are:

- **TSU-1/2** (in scope): A diskless or migrating topic switches to a consolidated diskless topic.
- **TSU-3/5** (in scope): A classic or tiered topic reaches CDT through the migrating or pure-diskless states. TSU-1/2 plus the classic-to-diskless switch enable this path.
- **TS-2 / TSU-4** (out of scope): Disable consolidation and revert a CDT to a pure diskless topic. CDT is a terminal state.
- **TS-4** (out of scope): A diskless-to-classic topic switcher. TS consolidation is a subprocess of that larger problem, and it solves a different one.
- **Classic to tiered**: The remote storage framework already implements this path.
- **Tiered to classic**: KIP-950 is the planned path.

## High-level architecture

### Read-write path

Diskless topics have leaders. Leadership and followers give locality and caching. If every broker is a replica, interconnectedness is high and the cache is inefficient: in the worst case every broker caches the same replica. A single replica is the other extreme. It can work in a small single-region or on-prem install, but fetching from the leader then incurs extra cross-region cost.

The better shape matches the Kafka replica-fetcher model. A leader replica handles produce traffic and replication. The leader or a follower can serve consume traffic (follower fetch). Interconnectedness stays relatively low. Cross-region traffic is avoided, or it moves to bucket-side replication. Caching is more efficient because a cached segment lives only where it is read.

### Consolidation pipeline

Without consolidation, diskless WAL segments are stored in object storage. They remain there until `log.local.retention.ms` elapses, then the broker deletes them.

With consolidation, a fetcher reads the oldest batches from the diskless WAL, in insertion order so ordering is preserved, and appends them to a per-partition `UnifiedLog` through the `Partition` class. The `RemoteLogManager` copies those local segments to remote storage the same way it does for a classic tiered topic. After remote storage confirms a batch, the pruner deletes the matching WAL data.

The fetcher splits interleaved WAL files into per-partition local segments. The `RemoteLogManager` then tiers those segments to remote storage. For the component breakdown, see [Implementation](#implementation).

### Log continuity

In Kafka tiered storage, tiered and local offsets can overlap, as KIP-405 defines. The split between diskless and classic local offsets is similar. Diskless offsets usually overlap local offsets because the local log is a cache, not persistent storage.

![Log continuity: diskless offsets overlap the local log](img/consolidation/log-continuity-1.png)

Depending on the cleanup schedule, diskless logs may totally overlap local logs and even reach deeper into the tiered offset range. That happens when older segments still hold data that has not been migrated to remote storage, so the broker cannot delete it yet.

![Log continuity: diskless offsets overlap both local and tiered offsets](img/consolidation/log-continuity-2.png)

That overlap is expected. The broker cleans up diskless segments periodically as it consolidates them. The offset concepts in play are:

| Concept                                       | Where it lives                                                        | Meaning                                                                                                                                             |
| --------------------------------------------- | --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Log start offset                              | `UnifiedLog.logStartOffset`                                           | The start of the whole (tiered + local) log. The `RemoteLogManager` advances it as remote segments are deleted.                                     |
| Log end offset (LEO)                          | `UnifiedLog.logEndOffset`                                             | The end of the local consolidated log.                                                                                                              |
| Local log start offset                        | `UnifiedLog.localLogStartOffset`                                      | Used for local retention; decides which local segments to delete.                                                                                   |
| Local log end offset                          | `UnifiedLog.logEndOffset`                                             | The consolidation frontier: offsets up to here have been materialized locally. The fetcher copies offsets above this from the diskless tier.        |
| Classic-to-diskless start offset (the *seal*) | `PartitionRegistration.classicToDisklessStartOffset` (KRaft metadata) | For a switched topic, the boundary between the classic prefix `[0, seal)` and the diskless region `[seal, LEO)`. Born-diskless topics have no seal. |
| Diskless WAL start                            | control plane `logs.log_start_offset`                                 | The WAL prune frontier: the first surviving WAL record. The pruner advances it as batches are confirmed in remote storage.                          |
| Diskless end offset                           | the diskless LEO                                                      | The end of the diskless WAL; effectively the produce high watermark.                                                                                |

### Read path

With consolidation, the broker can serve a consumer fetch from three sources:

- **Tiered offset space**: Classic log segments on remote storage (`[0, highestOffsetInRemoteStorage]`).
- **Diskless offset space**: WAL segments on remote storage.
- **WAL cache**: A local in-broker cache (a subset of the diskless offset space).

`ReplicaManager.fetchMessages` routes a consolidating partition as follows:

- If the fetch offset falls in the tiered range (below `localLogStartOffset`), the broker routes the request to the `RemoteLogManager`, as it does for any tiered topic.
- If the fetch offset is inside the local log, the broker reads the local log. If that read doesn't satisfy `minBytes`, the broker supplements with a synchronous diskless fetch starting at the local log end offset and merges the two through `ConcatenatedRecords.concat`. For the details, see [Consumer-side supplement](#consumer-side-supplement). The supplement avoids parking the consumer in the delayed-fetch purgatory at the local/diskless boundary when diskless data is already available.
- If the fetch offset is at or beyond the local log end offset, the broker serves the request from the diskless subsystem (cache or object storage).

If every partition in the request is consolidating, the broker applies the supplement inline and returns the response immediately. If the request mixes consolidating and pure-diskless partitions, the supplement and the diskless fetch run concurrently in `DelayedFetch.onComplete`, so latency is the slower of the two, not their sum.

#### Consumer-side supplement

```
consumer fetch (offset O, minBytes M)
   |
   +-- read local log [O, localLEO)
         |
         +-- bytes returned < M and O+read reached localLEO?
               |  yes
               +-- synchronous diskless fetch from localLEO
               +-- merge local ++ diskless via ConcatenatedRecords
               +-- return (high watermark and last stable offset taken from the diskless supplement)
         |  no (still inside local log, or error)
         +-- return local result
```

The supplement starts where the local read stops, not at a fixed boundary, and the broker issues it only after the local read reaches `localLEO`. Supplementing from below the seal would stitch the local prefix directly onto the diskless range and silently drop the committed range `[supplementStart, seal)`. The broker suppresses the supplement there. An empty local read never takes a supplement, because there's nothing for the supplement to continue. A local read that returns a preferred read replica or a remote storage redirect also takes no supplement. In those cases, the consumer fetches again from its own offset. In `DelayedFetch.onComplete`, the broker doesn't check `M` again before it issues the supplement.

#### Remote reads after WAL prune

After a batch is consolidated to remote storage and the WAL is pruned, data below the diskless WAL start lives only in the remote tier. If a fetch targets an offset in `[logStartOffset, disklessWALStart)` — for example after local-log loss, or a follower catching up — `DisklessLeaderEndPoint.fetch` signals `OFFSET_MOVED_TO_TIERED_STORAGE` and clears the records. The stock Kafka tier-state machine then rebuilds the leader-epoch cache and producer snapshot from remote storage before it resumes the WAL fetch.

That redirect only fires when RLMM has a readable (`COPY_SEGMENT_FINISHED`) segment covering `disklessWALStart - 1`, which is the offset the tier-state machine looks up. A born-diskless topic that just started consolidating can already have WAL start `S > 0` from pure-diskless retention while remote storage is still empty, or a switched topic can have a seal and later WAL copies that don't cover `S - 1`. The endpoint leaves `OFFSET_OUT_OF_RANGE` only after RLMM is ready, has no such segment, the fetch offset is below the WAL start, and the cross-tier earliest offset is absent. The fetcher then truncates the empty local log and starts at `S`. If RLMM is ready with no such segment while the cross-tier earliest offset is still below the diskless start, an `OFFSET_OUT_OF_RANGE` reset keeps the replica below `S` and retries with no backoff. In that case the endpoint returns `NOT_LEADER_OR_FOLLOWER` and sets `ConsolidationRemotePrefixUnknown` until RLMM reports coverage or the cross-tier earliest offset reaches the diskless start. If RLMM isn't ready, the list fails, or a covering segment is still transitional, the endpoint returns `NOT_LEADER_OR_FOLLOWER` so the fetcher retries with backoff at debug. Fetchers start in `applyLocalLeadersDelta` before `RemoteLogManager.onLeadershipChange`, and `isReady` can remain false until `__remote_log_metadata` catch-up, so that retry is the normal startup path. `ConsolidationRemotePrefixUnknown` is 1 while that wait is in progress; the broker logs a list failure at warn, unlike the unregistered and not-ready cases. Alert semantics, including why a brief 0 can appear across a re-arm, are in the `ConsolidationRemotePrefixUnknown` row of [Metrics](#metrics).

For a switched topic, the endpoint uses the seal as the lowest `disklessWALStart`. The control plane keeps the WAL start at the classic log start until the first prune moves it to the seal. Without that bound, a leader that lost its local log before that prune would read the first diskless batch at offset 0, and its local log would hide the remote prefix. `fetchEarliestLocalOffset` applies the same bound. The tier-state machine then starts the local log at the seal. If RLMM is ready and no segment covers `seal - 1`, the endpoint returns `NOT_LEADER_OR_FOLLOWER` and sets `ConsolidationRemotePrefixUnknown`. An `OFFSET_OUT_OF_RANGE` reset fetches the same offset again, because the cross-tier earliest offset is still below the seal.

If the cross-tier earliest offset is at the diskless start or past it, the endpoint returns `OFFSET_OUT_OF_RANGE` without asking RLMM. The reset then starts the local log at the cross-tier earliest offset. Retention or `DeleteRecords` can move that offset there. `DeleteRecords` at the seal of a switched topic runs only the local leg and leaves the WAL start at the classic log start.

A replica that hasn't rebuilt its tier state can't serve the prefix yet. This happens with an empty local log (a reassignment target, or a replica that lost its data) and again each time the WAL start moves past the rebuilt range and the fetcher rebuilds, because the rebuild clears the leader epoch cache before it restores it from remote storage. In both cases a consumer fetch of a retained offset gets the retriable `OFFSET_NOT_AVAILABLE`, so the consumer retries and keeps its position instead of resetting. A fetch of a deleted offset, and every replica fetch, still gets `OFFSET_OUT_OF_RANGE`. A replica with no local log for the partition also returns `OFFSET_NOT_AVAILABLE` to a consumer fetch below the seal. Watch `ConsolidationDeferredPrefixFetchRate` (see [Metrics](#metrics)) to find a replica that doesn't recover.

A `ListOffsets` lookup by timestamp on such a replica gets `OFFSET_NOT_AVAILABLE` too (`LEADER_NOT_AVAILABLE` before version 5). The broker searches its local log first and asks the control plane only if nothing there matches. The control plane searches from the first retained WAL batch on, so a local log that ends before the WAL start leaves a range that neither search reads. Without the error, the consumer would start at the WAL start and skip that range. The broker returns the error if the searchable end of the local log is before the WAL start, or before the seal on a switched topic. For a client lookup, the searchable end is the high watermark, or the last stable offset for `read_committed`, because the broker hides a match at or past that offset. After a restart with a stale high watermark checkpoint, a client lookup gets the error while the high watermark is before the WAL start. A replica lookup uses the log end offset. The broker reads the WAL start in the same control-plane call as the timestamp lookup. A match in the local log is still returned. Watch `ConsolidationDeferredListOffsetsRate` (see [Metrics](#metrics)) to find a replica that keeps deferring these lookups.

The deferral has these limits:

- It has no time limit. A replica that never rebuilds defers every consumer fetch of the prefix.
- The bound for a deleted offset on the diskless path can lag. It uses the cross-tier earliest offset from a cache with a TTL (`inkless.consume.cross.tier.log.start.cache.ttl.ms`, 10 seconds by default). A deleted offset below a stale bound defers until the bound catches up.
- The remote path defers only a read whose offset has no leader epoch in the epoch cache. A read with a known epoch and no remote segment keeps `OFFSET_OUT_OF_RANGE`, as on a classic tiered topic.

This is the read-from-remote path that lets a consolidated topic survive losing every local copy.

#### Followers

Followers must never replicate diskless records into their local log. When a partition has fully switched and a follower fetches at or beyond the seal, `fetchMessages` returns an empty response with the high watermark clamped to the seal. The classic fetcher loop then sees the partition as caught up and goes idle. In phase 1 of the switch, the follower keeps its classic local prefix intact and can still serve consumer reads from it. In phase 2, it deletes that prefix and serves reads below the seal from remote storage. For more information, see [Switch phases](CLASSIC_TO_DISKLESS_SWITCH.md#switch-phases). The consolidation fetcher writes the diskless region into the local log, on managed replicas only. For more information, see [how consolidation runs](#implementation).

### Cross-tier log start offset

On a consolidating born-diskless topic, the earliest readable offset eventually lives only in the remote tier: the diskless WAL is pruned and local segments are evicted, yet `ListOffsets(EARLIEST)` must still point at real data. When `retention.ms` expires the oldest remote segments, only the partition's classic leader observes the earliest offset advancing. Its `RemoteLogManager` raises `UnifiedLog.logStartOffset` as it deletes them. That value is broker-local. Followers fetch from the diskless WAL and never learn it, and the control plane's `log_start_offset` tracks only the WAL prune frontier, not the remote-retention frontier.

Without this feature, `ListOffsets(EARLIEST_TIMESTAMP)` (`--time -2`) served by any non-leader broker returned a stale `0`, pointing consumers at data that no longer exists. `EARLIEST_LOCAL_TIMESTAMP` (`--time -4`) is unaffected: on a consolidating partition, `DisklessFetchOffsetRouter` answers it from the local log of the broker that receives the request.

The leader is the only participant that knows the cross-tier earliest offset, but any broker must be able to serve it. The control plane is the source of truth, with a short-TTL cache:

- **Initialization.** While `remote_log_start_offset` is `NULL`, `EARLIEST` falls back to the WAL `log_start_offset`. The first consolidated prune locks the control-plane row, copies the old WAL start into `remote_log_start_offset`, and then advances the WAL start in the same transaction. This preserves a nonzero start when consolidation is enabled after pure-diskless retention. Until this handoff completes, `RemoteLogManager` keeps copying but defers its become-leader report and remote expiration instead of inferring an irreversible value from broker-local or remote metadata.
- **Write path (leader).** After initialization, the `RemoteLogManager` callback in `BrokerServer` reports each advance synchronously through `CrossTierLogStartReporter.report`, before the `RemoteLogManager` deletes the expired remote segments. The reporter drops non-advancing values and, on success, writes through to the cache. It also has a buffered `enqueue` path that `ReplicaManager` flushes on an interval, but production code doesn't call it. If the control plane is unavailable or rejects the report, the run ends with a retriable error before any deletion, and the next run retries. A broker crash or a control-plane outage can't lose a report that the deletion already made necessary. It is a no-op for non-consolidating and classic topics, and for strictly negative offsets. `0` is a valid value: it is the cross-tier earliest of a topic that starts consolidating before its WAL start advances.
- **Read path (any broker).** `FetchOffsetHandler` serves `EARLIEST` on a consolidating diskless topic through the `CrossTierLogStartCache` first. On a miss it queries the control plane and populates the cache. `DisklessFetchOffsetRouter` routes `EARLIEST` for every consolidating partition (born-diskless and switched alike) to this control-plane leg, never to the broker-local classic log. Managed replicas make that routing necessary. For AZ-aware clients, `InklessTopicMetadataTransformer` advertises a same-AZ replica (often a follower) as the partition leader, and a follower's local classic log start remains frozen at the switch. Serving `EARLIEST` from that local start would pin the client-visible earliest at a stale value, such as `0` after a `DeleteRecords` the follower never applied. The control-plane value is broker-agnostic. Any broker returns the same cross-tier earliest. Non-consolidating switched partitions keep serving `EARLIEST` from the classic leg while it still holds the pre-switch prefix.
- **Whole-log start and reclaim floor (leader).** The same control-plane value is the authoritative whole-log start and remote-retention reclaim floor for a consolidating partition, not the broker-local `UnifiedLog.logStartOffset`. On a newly elected leader whose classic prefix was already evicted, the leadership rebuild pins the local log start at the seal, and that start can only increment. Using it would over-reclaim the remote classic prefix `[earliest, seal)` and reject reads of that prefix as out-of-range. So `DisklessLeaderEndPoint` reports `min(X, localLogStart)` as the whole-log start, so a read of the surviving prefix redirects to the remote tier and the tier-state rebuild restarts at `X`. `RemoteLogManager` reads the raw value through `ReplicaManager.crossTierRemoteLogStartOffset` and uses it as the log-start-breach reclaim floor and become-leader report. The cleanup of segments from epochs older than the leader epoch cache deletes only the segments that end below the floor, because a leader's cache can lack older epochs while it rebuilds from remote storage. This runs on the `RemoteLogManager` leader, which under managed replicas differs from the broker that served a `DeleteRecords`, so a broker-agnostic source is mandatory.
- **Cache.** Caffeine-backed with a TTL and a monotonic `put` (a `Null` implementation disables it); owned by `SharedState`. A stale entry can only ever be too low (the safe direction), so it only delays when a retention advance becomes visible off-leader.
- **Storage.** The value is kept in `logs.remote_log_start_offset` (migration `V16`). Migration `V29` initializes it during the first consolidated prune, and later updates advance it only forward through `advance_cross_tier_log_start_offset_v1`. `list_offsets_v1` (migration `V17`) returns it for `EARLIEST`, while `EARLIEST_LOCAL` keeps returning `log_start_offset`.

Write pressure is negligible. Remote retention advances rarely (per `RemoteLogManager` expiration cycle). Each advance is one synchronous control-plane call per partition, and the reporter skips values that don't strictly advance.

For configuration and JMX metrics, see [Configuration](#configuration) and [Metrics](#metrics). For system tests that exercise this path, see [Testing](#testing).

## Implementation

The design reuses the replica-fetcher machinery with a custom `LeaderEndPoint` that fetches from the diskless tier instead of from a leader broker. That reuses `UnifiedLog`, `RemoteLogManager`, and `AbstractFetcherThread`, and it keeps the diskless-specific logic isolated.

### Components

| Component                       | Role                                                                                                                                                                                                                                           |
| ------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ConsolidationFetcherManager`   | Custom `AbstractFetcherManager`. Owns `ConsolidationFetcherThread`s; receives partition add/remove from `ReplicaManager`.                                                                                                                      |
| `ConsolidationFetcherThread`    | Extends `ReplicaFetcherThread`. Overrides `toMemoryRecords` (for `ConcatenatedRecords`) and `processPartitionData` (to stamp the diskless leader epoch and update lag metrics).                                                                |
| `DisklessLeaderEndPoint`        | Custom `LeaderEndPoint`. Fetches batch data and offsets from the diskless tier via the shared `FetchHandler`/`FetchOffsetHandler`; implements `OffsetsForLeaderEpoch` against the seal/diskless LEO; signals `OFFSET_MOVED_TO_TIERED_STORAGE`. |
| `ConsolidationReconciler`       | Decides, per partition, whether consolidation can start now (`Ready`), should wait (`Retry`), or cannot (`Failed`).                                                                                                                            |
| `ConsolidatedDisklessLogPruner` | Scheduled job that prunes WAL batches once they are confirmed in remote storage.                                                                                                                                                               |
| `ConsolidationMetrics`          | Per-partition and broker-aggregate lag gauges.                                                                                                                                                                                                 |

`ReplicaManager` wires these components and instantiates them only when `diskless.remote.storage.consolidation.enable=true`.

### Sequence

The change adds a reconciler gate, the diskless leader epoch (`disklessLeaderEpoch`), the `OFFSET_MOVED_TO_TIERED_STORAGE` recovery path, and cold-path reads with a dedicated quota. It moves WAL pruning out of the `RemoteLogManager` into a scheduled `ConsolidatedDisklessLogPruner`.

```mermaid
sequenceDiagram
    autonumber
    participant RM as ReplicaManager
    participant CR as ConsolidationReconciler
    participant CFM as ConsolidationFetcherManager
    participant CFT as ConsolidationFetcherThread
    participant DLE as DisklessLeaderEndPoint
    participant UL as UnifiedLog
    participant FH as FetchHandler
    participant RLM as RemoteLogManager
    participant PRUNER as ConsolidatedDisklessLogPruner
    participant CP as Control Plane
    participant RS as Remote Storage

    rect rgba(255, 255, 255, 0)
    note over RM,UL: Arm - on applyDelta()
    RM->>UL: create Partition + UnifiedLog<br/>(diskless.enable=true and remote.storage.enable=true)
    RLM->>UL: findHighestRemoteOffset(), seed highestOffsetInRemoteStorage
    RM->>CR: reconcile partition
    CR->>CR: Ready / Retry / Failed<br/>(diskless implies remote invariant, seal, initial offset)
    CR->>CFM: arm fetcher (Ready only)
    CFM->>CFT: assign partition<br/>(initialFetchOffset, prune floor >= max(seal, logStartOffset))
    end

    rect rgba(255, 255, 255, 0)
    note over CFT,RS: Fetch loop - maybeTruncate() then maybeFetch()
    CFT->>DLE: buildFetch() / fetch()
    DLE->>UL: next fetch offset (local LEO)
    DLE->>FH: fetch(offset)
    FH->>CP: find batches (on coordinate-cache miss)
    CP-->>FH: batch coordinates
    FH->>RS: read batch data (cold path, bypass ObjectCache)
    RS-->>FH: records
    FH-->>DLE: ConcatenatedRecords
    DLE-->>CFT: fetchResponse
    CFT->>CFT: stamp the diskless leader epoch
    CFT->>UL: append to local log
    UL-->>CFT: ack
    note over CFT,FH: Rate-limited by diskless.consolidation.fetch.rate.limit.bytes.per.second (dynamic)
    end

    alt fetch offset below disklessWALStart (WAL pruned, data remote-only)
    DLE-->>CFT: OFFSET_MOVED_TO_TIERED_STORAGE
    CFT->>RS: rebuild leader-epoch cache + producer snapshot from remote
    RS-->>CFT: restored state
    CFT->>DLE: resume fetch at remote-restored offset
    end

    rect rgba(255, 255, 255, 0)
    note over RLM,RS: Tier - async, leader only
    RLM->>RS: copy closed local segment to remote
    RS-->>RLM: ack
    RLM->>UL: update highestOffsetInRemoteStorage
    end

    rect rgba(255, 255, 255, 0)
    note over PRUNER,RS: WAL prune: scheduled, every inkless.consolidation.cleanup.interval.ms
    PRUNER->>UL: read highestOffsetInRemoteStorage
    PRUNER->>PRUNER: safe prune offset = getSafeConsolidatedDisklessPruneOffset<br/>(floor >= max(seal, logStartOffset))
    PRUNER->>CP: pruneDisklessLogs<br/>(eligible partitions, configured cap)
    CP->>CP: prune_batches_below_highest_tiered_offset_v2<br/>(one transaction per partition)
    CP->>CP: lock one partition only when work exists
    CP->>RS: delete up to the configured cap of WAL batches below the keep-offset<br/>(selected at a batch boundary from highestOffsetInRemoteStorage)
    CP->>CP: advance logs.log_start_offset, including an empty switched log
    note over CP,RS: Empty WAL files are removed by the existing file-cleaner path
    end

    note over UL: Local segments are reclaimed by standard local retention (local.retention.* via localLogStartOffset), not by consolidation.<br/>Cross-tier earliest offset and consumer-side supplement are covered in their own sections.
```

1. On `applyDelta()` in `ReplicaManager`, a partition change starts the process. `ReplicaManager` creates `Partition` objects and `UnifiedLog` objects for diskless partitions where both `diskless.enable=true` and `remote.storage.enable=true`. The `ConsolidationReconciler` decides whether to arm a consolidation fetcher for each. Enabling `remote.storage.enable=true` on an already-diskless topic co-commits a leader-epoch bump with the `ConfigRecord`, so the broker re-enters this path instead of waiting for a later restart or reassignment.
2. Once armed, the partition is assigned to a `ConsolidationFetcherThread`. The thread's `leader` is a `DisklessLeaderEndPoint`. The fetch loop is the standard `maybeTruncate()` then `maybeFetch()`:
   - `buildFetch()` constructs fetch requests for each partition it fetches.
   - `fetch()` calls the `FetchHandler`, which resolves batch coordinates (from the coordinate cache or the control plane) and batch data (from the Caffeine cache or object storage, via the cold path; see [Cache pollution](#cache-pollution-cold-path)).
   - The thread appends the returned records to the local `UnifiedLog`.
3. The `RemoteLogManager` asynchronously copies closed local segments to remote storage and updates `highestOffsetInRemoteStorage` on the `UnifiedLog`. The `ConsolidatedDisklessLogPruner` then marks the now-tiered WAL batches for deletion in the control plane, advancing the diskless WAL start.

### `ConsolidationReconciler` state machine

The reconciler runs per partition before a fetcher is armed. It enforces the `diskless.enable ⟹ remote.storage.enable` invariant and handles the seal boundary.

```mermaid
flowchart TD
    start([Partition becomes online]) --> seal{classicToDisklessStartOffset?}
    seal -- "NO_CLASSIC_TO_DISKLESS_START_OFFSET\n(born-diskless)" --> ready[Ready: arm at initialFetchOffset]
    seal -- "SWITCH_PENDING" --> retry[Retry: classic switch in progress]
    seal -- "seal >= 0" --> remote{remote.storage.enable?}
    remote -- "off" --> failed[Failed: invariant violation\nsee FailedPartitionsCount]
    remote -- "on" --> phase{classicPrefixInRemoteStorage?}
    phase -- "false (phase 1)" --> retry3[Retry: classic prefix not in remote storage yet]
    phase -- "true (phase 2)" --> leo{local LEO vs seal?}
    leo -- "LEO < seal, leader" --> rebuild[Ready: arm at LEO\nrebuild classic prefix from remote\nvia OFFSET_MOVED_TO_TIERED_STORAGE]
    leo -- "LEO < seal, follower" --> retry2[Retry: wait for classic catch-up fetcher]
    leo -- "LEO >= seal" --> resume[Ready: arm at LEO\nprune floor at least max of seal and logStartOffset]
    failed --> fenced[Partition stays online for reads/writes\nFailed flag clears on next leader-epoch change]
```

A `Failed` partition stays online and remains readable and writable. Consolidation doesn't run, so the local log doesn't grow unbounded into an untiered diskless log. `FailedPartitionsCount` surfaces this per-partition state. If the failure is an invariant violation, set `remote.storage.enable=true`. The controller co-commits a leader-epoch bump so reconciliation runs again.

The controller-side `DisklessWithoutRemoteStorageCount` separately inventories every diskless topic where `remote.storage.enable` is `false` or unset, including born-diskless topics that never enter the `Failed` state. Those topics don't consolidate until an operator sets `remote.storage.enable=true` while consolidation is on.

### Diskless leader epoch for truncation

Diskless records are produced with leader epoch 0. Appending them after a switched partition's classic prefix (which carries higher classic epochs) would break `LeaderEpochFileCache` monotonicity and disable `OffsetsForLeaderEpoch` divergence truncation.

The controller captures a frozen diskless leader epoch (`disklessLeaderEpoch`) at the `initDisklessLog` commit and persists it in KRaft metadata as a tagged field on `PartitionRegistration`. Then:

- `ConsolidationFetcherThread.maybeStampDisklessLeaderEpoch` stamps the diskless leader epoch onto each materialized batch in place (the partition leader epoch is outside the batch CRC, so no checksum recompute is needed). Born-diskless partitions with no diskless leader epoch are left at epoch 0.
- `DisklessLeaderEndPoint.fetchEpochEndOffsets` answers `OffsetsForLeaderEpoch` for followers:
  - A queried epoch below the diskless leader epoch returns the seal, so a stale classic tail past the seal truncates back to it. Collapsing every classic epoch to the seal is correct because the classic prefix `[0, seal)` is committed and identical across replicas.
  - A replica with a divergent prefix deletes and recreates its log before it consolidates. For more information, see [Divergent classic tails in phase 2](CLASSIC_TO_DISKLESS_SWITCH.md#divergent-classic-tails-in-phase-2).
  - In phase 2, the tier-state machine doesn't use this answer to rebuild the prefix. It looks up the remote segment that holds `seal - 1` in `lastClassicLeaderEpoch` and starts the local log at the seal.
  - A queried epoch equal to or greater than the diskless leader epoch (or a born-diskless partition without one) returns the current diskless LEO.

`DisklessLeaderEndPoint.resolveLeaderEpoch` applies the same region logic to list-offsets results, because `FetchOffsetHandler` stamps a placeholder epoch of 0 that cannot be trusted.

Consumers get the same epoch. `ReplicaManager.fetchDisklessMessages` sets the diskless leader epoch on the batches that a switched partition serves from diskless storage. The epoch of a consumer position past the seal is then a diskless leader epoch, whether the broker served the fetch from diskless storage or from the consolidated local log. `ReplicaManager.lastOffsetForLeaderEpoch` answers `OffsetsForLeaderEpoch` for consumers:

- A queried epoch below `initialDisklessLeaderEpoch` is a classic epoch. It gets the answer of the local classic log, if that answer is at or below the seal. Otherwise the broker returns the seal, because a classic epoch ends there at the latest. The local log has no answer if none of its cached epochs is greater than the queried one. That happens on a follower that appended no batch after the partition lost the records of that epoch. A consumer whose position past the seal has a classic epoch read records that the partition lost, and the answer tells the consumer to truncate.
- A replica whose high watermark is below the seal doesn't hold the classic prefix, and it returns `NOT_LEADER_OR_FOLLOWER` for a classic epoch. This rule applies to the leader too. In phase 2 any replica can lead with such a log, such as a replica that a reassignment adds. Its leader epoch cache then maps the current leader epoch, or the epoch of its last record, to its log end offset. A consumer at or below the seal would truncate to that offset. The consumer and the classic replica fetcher retry the error. Consolidation rebuilds the log from remote storage up to the seal. If retention or `DeleteRecords` already removed the whole prefix, the consolidation fetcher starts the log at the cross-tier earliest offset. Both steps set the high watermark to the new log start. That offset is the seal or a later one, so the lookup of a classic epoch then succeeds.
- A queried epoch at or after `initialDisklessLeaderEpoch` returns the diskless LEO, and never less than the seal.
- `initialDisklessLeaderEpoch` is the diskless leader epoch of the seal commit. The controller sets `disklessLeaderEpoch` again when phase 2 starts, so the epoch of a consumer position can be an earlier value than the one in the local log. The record that starts phase 2 and a lowered seal keep `initialDisklessLeaderEpoch`.
- A partition that switched before the registration kept `initialDisklessLeaderEpoch` has no value for it. The broker then compares the queried epoch with `disklessLeaderEpoch`.

`ListOffsets` returns a leader epoch with each offset, and a client can validate a position at that offset and epoch with `OffsetsForLeaderEpoch`. `FetchOffsetHandler` sets a placeholder epoch of 0 on each control-plane result. On a switched partition, `DisklessFetchOffsetRouter` replaces the placeholder:

- An offset at or past the seal gets `disklessLeaderEpoch`, the epoch that a consumer fetch stamps on the same offsets. `OffsetsForLeaderEpoch` answers that epoch with the diskless LEO. The client keeps its position.
- An offset below the seal doesn't get a leader epoch, because the broker doesn't know its classic epoch. The control plane returns such an offset for `EARLIEST` until retention deletes the classic prefix. Without an epoch, the client skips the validation.
- A result from the local log keeps the epoch of the local record.
- Born-diskless partitions keep the placeholder, because `OffsetsForLeaderEpoch` answers every epoch on them with the diskless LEO.

The controller records `disklessLeaderEpoch` as a leader epoch of the partition, so it's never greater than the leader epoch of the metadata response from the same broker. A client that records the epoch from `ListOffsets` as the last seen leader epoch doesn't reject that metadata as stale.

> **Upgrade caveat.** Partitions switched before this change carry a seal but no diskless leader epoch, so they reach the LATEST-LEO branch and keep the pre-divergence-truncation behavior until they are re-switched, a safe fallback that does not change correctness.

### Cache pollution: cold path

Consolidation reads data that consumers will likely never touch. Routing those reads through the same hot path as consumer fetches would pull WAL data into the Caffeine `ObjectCache` and evict useful entries.

The mitigation is cold-path routing (KC-171), not OS-level page-cache workarounds. The consolidation `Reader` fetches old (lagging) data through `backgroundStorage`, bypassing the `ObjectCache`. Recent data still uses the cache for hits on producer-cached and consumer-cached ranges. The cold path reuses the consolidation data thread pool; it doesn't allocate a separate pool. You can rate-limit it as a safety valve with `diskless.consolidation.fetch.lagging.request.rate.limit`.

> The original design also considered direct I/O, `posix_fadvise(DONTNEED)`, memory-mapped files, and broker separation. None of those OS-level mitigations were implemented. The cold-path approach avoids polluting the Inkless object cache, which is the directly contended resource, without modifying Kafka's I/O layer.

### Fetch quota

Consolidation reads from object storage use a dedicated `ReplicationQuotaManager` (`DisklessConsolidationFetch` quota type), so they aren't mixed into inter-broker replication throttling. `diskless.consolidation.fetch.rate.limit.bytes.per.second` configures it. This is a dynamic broker config. Set it to `0` to pause all consolidation fetches. Set it to `Long.MAX_VALUE` to disable the limit. The reconciler marks consolidating topics throttled when it arms their fetchers, so bytes are recorded to the quota sensor.

## Retention and expiration

Cleanup is asynchronous. Retention time and size configs for diskless topics match Kafka, except for the retention check interval:

|                            | Config                                                     |
| -------------------------- | ---------------------------------------------------------- |
| Retention time (whole log) | `retention.ms`, `log.retention.ms` / `.hours` / `.minutes` |
| Retention time (local log) | `local.retention.ms`, `log.local.retention.ms`             |
| Retention size (whole log) | `retention.bytes`, `log.retention.bytes`                   |
| Retention size (local log) | `local.retention.bytes`, `log.local.retention.bytes`       |
| WAL prune interval         | `inkless.consolidation.cleanup.interval.ms`                |

When remote logs are in play, `retention.ms` and `retention.bytes` are the whole-log expiration (local plus remote), consistent with classic tiered topics. `local.retention.*` keep their existing meaning for the local portion.

`RemoteLogManager` enforces that whole-log expiration. `ConsolidatedDisklessLogPruner` removes only WAL data that remote storage has confirmed. `RetentionEnforcer` skips an actively consolidating topic when remote copy is enabled, so the WAL-only retention path leaves that topic alone. A consolidating topic with `remote.log.copy.disable=true` keeps WAL retention: the pruner waits for a remote offset that never advances.

When consolidation is enabled, the enforcer reads `isConsolidatingDisklessTopic` on each cycle. The scheduler's partition list is a five-minute cache of diskless partitions, and a topic can start consolidating inside that window. Pure diskless topics still go through `RetentionEnforcer`. With `diskless.remote.storage.consolidation.enable` set to `false`, `RetentionEnforcer` still runs for every diskless topic.

![Retention: tiered [0,249], local [250,299], diskless [240,350]. Diskless overlaps both](img/consolidation/retention.png)

### WAL pruning

`ConsolidatedDisklessLogPruner` runs only on each partition leader and spreads its led partitions across `inkless.consolidation.cleanup.interval.ms` (default 1 minute) with a +/-25% random delay instead of pruning every replica together in one burst. When a prune hits `inkless.consolidation.cleanup.max.batches.per.request`, the leader reschedules that partition for the next scheduler tick so backlogs keep draining in bounded transactions. It handles each consolidating partition independently and skips partitions in `SWITCH_PENDING` or in phase 1 of the switch:

1. It reads `highestOffsetInRemoteStorage` from the `UnifiedLog` (skips if negative: remote storage is not active yet).
2. It computes a safe prune offset: for born-diskless topics that is `highestOffsetInRemoteStorage`; for switched topics it normally uses `partition.getSafeConsolidatedDisklessPruneOffset(...)`, which protects the seal and the partition's consolidation prune floor. If remote storage ends at `seal - 1` before that floor is ready, it uses `seal - 1` to initialize the cross-tier start without including any diskless batches.
3. It submits the eligible partitions to `controlPlane.pruneDisklessLogs` with the configured cap. The control plane runs `prune_batches_below_highest_tiered_offset_v2` for each partition in its own transaction. It skips the lock when `log_start_offset` is already past the requested offset and the control plane has set `remote_log_start_offset`. Otherwise, it locks only that partition for the delete. The first prune copies the pre-prune `logs.log_start_offset` into `logs.remote_log_start_offset`, including for an empty log. A switched empty log at `seal - 1` advances to the seal so the handoff completes.
4. It deletes at most `inkless.consolidation.cleanup.max.batches.per.request` batches per partition per attempt. The default is `2000` batches. Set `0` for no cap. A capped delete advances the WAL start to the first retained batch, and later runs continue the backlog.
   At the defaults, a 1,000,000-batch backlog takes about 500 minutes, or 8 hours, to drain.
5. On success, `maybeAdvanceConsolidationPruneFloor` advances the partition's consolidation prune floor.

The reconciler sets the prune floor to at least `max(seal, logStartOffset)` when it arms consolidation (`ensureConsolidationPruneFloorAtLeast`), so a switched partition's classic prefix is never pruned from the WAL before it is safely in remote storage.

The pruner skips phase 1 because the first prune completes the cross-tier start handoff, and remote expiration waits for that handoff. In phase 1, the followers stopped fetching at the seal and serve the classic prefix from their local logs. If the leader uploads the prefix and the controller commits phase 2 late, a prune in that window lets remote expiration move the leader's log start while the followers keep theirs. The first pruner run in phase 2 completes the handoff.

`highestOffsetInRemoteStorage` only grows. A truncation keeps it. A replica that led an older epoch can upload a classic tail past the seal before an unclean leader election replaces it. If that replica kept its log, the pruner on it would delete the diskless batches from the seal on before consolidation uploads them. In phase 2, the broker recreates a replica whose classic tail runs past the seal or whose highest offset in remote storage isn't below its log end offset. A remote log task that read the log before a truncation doesn't install the offset that it computed, so a log that the broker keeps never gets that offset. For more information, see [Divergent classic tails in phase 2](CLASSIC_TO_DISKLESS_SWITCH.md#divergent-classic-tails-in-phase-2).

#### A replica that rebuilds again and again

The pruner doesn't read the fetch position of any replica, including the replica on its own broker. A replica that lags behind the WAL start rebuilds its tier state from the remote segment that covers the offset before the WAL start. It then resumes at the end of that segment. If a prune moves the WAL start past the replica before it catches up, the replica needs another rebuild. Each rebuild downloads the epoch checkpoint and the producer snapshot of one segment and discards the local log of the replica. While the epoch cache is rebuilt, consumer fetches of the prefix get `OFFSET_NOT_AVAILABLE`.

The replicas of a partition read the same WAL objects from the same object storage, and the control plane keeps one WAL start for the partition. The pruner on one broker moves the WAL start when remote storage confirms a segment. The replica on another broker can be slower. A throttled fetcher or a busy broker slows it, and a replica with a new empty disk starts far behind. The loop starts only if that replica is still below the WAL start after each prune.

A replica that copies the WAL as fast as producers write it stays at or after the WAL start, and the loop doesn't start. A slow replica can loop, because the design doesn't bound the time.

The segment size sets how far each prune moves the WAL start. The pruner deletes WAL batches up to the end of the newest uploaded segment, at most `inkless.consolidation.cleanup.max.batches.per.request` batches per partition each run:

- Small segments upload often. The WAL start stays close to the log end. A replica tolerates little lag and rebuilds sooner.
- Large segments upload rarely. A replica tolerates more lag, but the WAL keeps more data for longer, and each prune moves the WAL start further.

Inkless doesn't change the rebuild, and the pruner doesn't wait for a slow replica. You find the loop with a metric and stop it with settings.

To find the loop, watch `ConsolidationTierRebuildRequests` (see [Metrics](#metrics)). The loop shows as a count that keeps rising for one partition, such as one rebuild per minute for an hour. If the count stops after a few increases, the replica caught up.

The upstream `BuildRemoteLogAuxStateRequestsPerSec` and `BuildRemoteLogAuxStateErrorsPerSec` meters in `kafka.server:type=BrokerTopicMetrics` count the same rebuilds per topic. If the errors meter rises with the requests meter, the rebuild fails. Check the fetcher log before you change the prune settings. If only the requests meter rises, the prune outruns the replica.

Settings 1 and 2 slow the prune. Setting 3 speeds up the fetcher.

> **Caution**
> A `inkless.consolidation.cleanup.max.batches.per.request` of `0` removes the cap. A cap below the batch creation rate per interval makes the WAL grow until you restore it.

Use the settings to stop the loop:

1. Raise `inkless.consolidation.cleanup.interval.ms`. The pruner then runs less often.
2. Lower `inkless.consolidation.cleanup.max.batches.per.request` to a positive value. Each prune then moves the WAL start by fewer batches.
3. Raise or remove `diskless.consolidation.fetch.rate.limit.bytes.per.second`, if a limit throttles the fetcher.

Slowing the prune keeps more batches in the WAL for longer. The WAL then uses more object storage until the replica catches up. Restore the settings afterward.

The `PruneDisklessLogsQueryTime` and `PruneDisklessLogsQueryRate` metrics record one sample per partition, not one sample per scheduled pruner tick. `ConsolidationPruneTotalTime` records each non-empty scheduler tick slice (idle ticks skip histogram recording). `ConsolidationPruneErrorRate` counts ticks that fail with an exception. When the control plane is unavailable, that tick doesn't increment the counter.

### WAL segment deletion

- The control plane selects a keep-offset at a batch boundary from `highestOffsetInRemoteStorage` and deletes at most `inkless.consolidation.cleanup.max.batches.per.request` batches per partition per attempt. An empty switched log still advances its WAL start from `seal - 1` to `seal` during the handoff.
- The existing `mark_file_to_delete_v1` / file-cleaner path removes files that become empty (no remaining batch metadata).

## Reassignment

Because all data is in object storage, reassignment uses the target replicas directly, not a merged original-plus-adding list. When a consolidating partition moves to a new broker, consolidation resumes from object storage: the reconciler arms the fetcher at the current LEO, the fetcher drains the diskless WAL into the local log, and the `RemoteLogManager` tiers it. `InklessConsolidatedDisklessReassignmentTest` covers this end-to-end. When a replica is removed, the broker cleans up its local log on the normal stop-replica path.

A partition switched from classic is the exception while its classic prefix is only on the replicas' local disks (phase 1). The controller stages its reassignment as it does for a classic topic. For more information, see [Switch phases](CLASSIC_TO_DISKLESS_SWITCH.md#switch-phases).

## Migrate untiered diskless topics

A diskless topic with `remote.storage.enable` set to `false` or unset has no remote tier, which this guide calls an untiered topic. A cluster with consolidation off creates every diskless topic as untiered, because the controller rejects `diskless.enable` together with `remote.storage.enable` there. Enabling consolidation on the cluster doesn't consolidate these topics.

The controller doesn't create untiered topics when consolidation is on, and it rejects a change that turns remote storage off for a diskless topic. Untiered topics that already exist keep working, and routine alters on them still succeed. To consolidate one, migrate it.

### Before you start

- **Find the topics.** `DisklessWithoutRemoteStorageCount` counts every diskless topic where `remote.storage.enable` is `false` or unset. Use `kafka-topics.sh --describe` to list them.
- **Choose `log.local.retention.ms` and `log.local.retention.bytes`.** Both default to `-2`, which resolves to `retention.ms` and `retention.bytes`. Without a bound, a migrated topic keeps its full retention window on the local disk of every replica. The broker has no diskless-specific default. The new disk need is the local retention window multiplied by the throughput and the replication factor, and all of it is new because the brokers don't store the topic's data locally today. This estimate is the steady state. While a replica backfills the existing WAL, local retention doesn't delete a segment that remote storage doesn't cover yet, so disk use can exceed the estimate until uploads catch up. Keep headroom for the backlog. To pace or pause the backfill, change `diskless.consolidation.fetch.rate.limit.bytes.per.second` at runtime. The value `0` pauses consolidation. The limit applies per broker, to every consolidating partition on that broker, including topics that already migrated.
- **Check the retention of each topic.** With remote storage on, the controller rejects a topic whose local retention is larger than its `retention.ms` or `retention.bytes`. A topic that uses the broker default gets that default as its local retention. So the alter of a topic with `retention.ms=300000` fails with `INVALID_CONFIG` when `log.local.retention.ms=600000`. For such a topic, set `local.retention.ms` or `local.retention.bytes` at or below its retention in the same alter. A topic with unlimited retention (`-1`) passes this check.
- **Check the other remote storage configs.** The alter also fails for a topic with `remote.log.copy.disable=true` or with a `cleanup.policy` other than `delete`. A cluster with consolidation off accepts these values on a diskless topic. Change them before the alter, or in the same alter.
- **Configure tiered storage.** `remote.log.storage.system.enable` makes each broker load the remote storage manager at startup. A cluster without tiered storage needs three settings first: `remote.log.storage.manager.class.name`, the backend settings of that plugin, and the connection settings of the remote log metadata manager. The `inkless.storage.*` configs don't configure the remote tier. A broker with the flag and no plugin class doesn't start.
- **Plan for no revert.** After the alter, the controller rejects `remote.storage.enable=false` and deleting the key. Try the alter on one topic with realistic retention before you alter the others.

#### Where to set the local retention

Set `log.local.retention.ms` and `log.local.retention.bytes` in the configuration of every broker and every dedicated controller, with the other flags in the procedure. The controller validates the alter with its own values. If its values differ from the brokers' values, the controller checks the topic retention against a local retention that the brokers don't apply. Every topic that uses `-2` picks them up, including classic tiered topics.

> [!WARNING]
> The controller then rejects every alter of a tiered topic whose `retention.ms` or `retention.bytes` is below the new default, also an alter of an unrelated config. It also rejects a create of such a topic, including a diskless create without `remote.storage.enable`, because the controller turns remote storage on before it validates the create. Before you set the defaults, find these topics and give each one a topic-level `local.retention.*` value. Give new topics with a short retention a topic-level value in the create.

To bound only the migrated topics, set `local.retention.ms` and `local.retention.bytes` on each topic in the alter instead. A topic-level value overrides the broker default, including an explicit `-2`. A topic with `local.retention.ms=-2` or `local.retention.bytes=-2` resolves to its full `retention.*` and ignores the broker bound. Remove that override or set a bound.

Use the broker defaults in demo and test setups, so that new consolidating topics start with a bounded local log.

#### Change the local retention later

`log.local.retention.ms` and `log.local.retention.bytes` can change without a restart, for the whole cluster or for one broker:

```bash
bin/kafka-configs.sh --bootstrap-server <broker>:9092 --alter \
  --entity-type brokers --entity-default \
  --add-config log.local.retention.ms=1800000
```

A new value applies to every topic that has no topic-level `local.retention.ms` or `local.retention.bytes`. Use `--entity-default`, so that every broker and the controllers use the same value. A per-broker value can differ from the value that the controller validates the alter with. To change one topic, alter the topic-level config instead. A longer window grows the disk use of every replica. With a larger default, the controller rejects every alter of a tiered topic whose retention is below the new value. Before you raise the default, give these topics a topic-level `local.retention.*` value. Inkless doesn't test a change under load, so change the value in small steps and watch disk use.

### Procedure

> [!CAUTION]
> Don't create topics during the rolling restart. Until every node runs the new configuration, a new diskless topic can get remote storage while its replicas are on brokers without tiered storage.

1. Enable `diskless.managed.rf.enable`, `remote.log.storage.system.enable`, and `diskless.remote.storage.consolidation.enable` on every broker and every dedicated controller, and set the local retention defaults on both, with a rolling restart. A controller without these flags rejects the alter because it validates against its own configuration, but the restart doesn't change any existing topic and the migration doesn't need `diskless.allow.from.classic.enable`, which enables the separate switch of classic topics to diskless.
2. Optional: if the topic has replication factor 1, raise the replication factor. For the steps and the tradeoff, see [Raise the replication factor](#raise-the-replication-factor).
3. Alter one topic: set `remote.storage.enable=true` with an incremental alter.

The alter starts consolidation for the topic. The controller commits a leader epoch change for every partition of the topic together with the config change, and the brokers arm consolidation on that change. A partition without a leader starts when the controller elects one. Client routing for the topic changes with the alter: `InklessTopicMetadataTransformer` picks a same-AZ replica, then a cross-AZ replica, and otherwise reports the partition as unavailable. Within the chosen replica set, the transformer selects the controller leader when it is a candidate, and hashes otherwise. The transformer routes this way at every replication factor, because only a replica stores the local log that serves reads. An untiered topic with replication factor 1 keeps hash-based routing: the transformer hashes the partition over the alive brokers in the client zone, or over all alive brokers when that zone has none or the client has no zone. Watch cross-AZ traffic, partition availability, and local disk use after each alter.

A topic whose WAL retention already advanced the log start offset past 0 migrates the same way. Consolidation starts the local log at the WAL start when no remote segment covers the earlier offsets.

### Raise the replication factor

A diskless topic created with replication factor 1 keeps one replica after the migration. Clients in every zone read from that replica, so consumers outside its zone read cross-AZ, and the partition is unavailable while its broker is down. To keep reads in the client zone and the partition available, raise the replication factor with a partition reassignment, before or after the alter of `remote.storage.enable`. Each replica builds its local log from object storage, so the reassignment doesn't copy data between brokers.

1. Write the target replicas to a JSON file. List the assigned replica first. For an untiered topic with replication factor 1, `kafka-topics.sh --describe` reports the broker that the transformer selected, not the assigned replica. For that topic, read the assignment from the metadata log with `kafka-metadata-shell.sh`. The following example moves partition 0 of `orders` from broker 1 to brokers 1, 2, and 3:

   ```json
   {"version": 1, "partitions": [{"topic": "orders", "partition": 0, "replicas": [1, 2, 3]}]}
   ```

2. Start the reassignment:

   ```bash
   bin/kafka-reassign-partitions.sh --bootstrap-server <broker>:9092 \
     --reassignment-json-file reassign.json --execute
   ```

3. Check the reassignment, then the replicas:

   ```bash
   bin/kafka-reassign-partitions.sh --bootstrap-server <broker>:9092 \
     --reassignment-json-file reassign.json --verify
   bin/kafka-topics.sh --bootstrap-server <broker>:9092 --describe --topic orders
   ```

After the alter, each new replica creates a local log and consolidates from object storage. The catch-up time and the object-store reads grow with the backlog. Check that every replica reaches the end offset before you rely on the new replication factor. Before the alter, a new replica has no local log, because the topic is still untiered. The alter then creates the local logs.

### Verify

For each partition, check the following:

- A local log exists and grows.
- The control-plane `log_start_offset` advances. This proves tiering, because WAL pruning requires the remote tier to cover the offset.
- Remote segments appear. `kafka-get-offsets.sh --topic <topic> --time latest-tiered` returns the highest tiered offset.
- `FailedPartitionsCount` and `BuildRemoteLogAuxStateErrorsPerSec` stay at 0.
- `DisklessWithoutRemoteStorageCount` drops by one for each topic you alter.

Tiering starts when the active local segment rolls, at `segment.bytes` or `segment.ms`. Until then, `log_start_offset` doesn't advance and no remote segment appears. With the defaults, a topic with low throughput can take days to roll.

### Roll back

Inkless doesn't support a rollback. You can't revert the alter for one topic. While consolidation is on, the controller rejects `remote.storage.enable=false` and deleting the key for a diskless topic, also together with `remote.log.delete.on.disable=true`.

Inkless doesn't support turning off `diskless.remote.storage.consolidation.enable` for the cluster, and doesn't test it. Don't turn it off on a cluster that has migrated topics.

---

## Configuration

Broker-level configs live in `ServerConfigs` (no prefix) and `InklessConfig` (under the `inkless.` prefix). The auto-generated reference is in [configs.rst](configs.rst).

### Feature flag and dependencies

| Config                                         | Default | Meaning                                                                                                                                                  |
| ---------------------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `diskless.remote.storage.consolidation.enable` | `false` | Enables the consolidation framework. Requires `diskless.managed.rf.enable=true` and `remote.log.storage.system.enable=true`. `diskless.allow.from.classic.enable=true` requires this flag. |

Per topic, consolidation runs when `diskless.enable=true` and `remote.storage.enable=true`. The classic-to-diskless switch sets both atomically. A born-diskless topic consolidates when it is created with both, or when `remote.storage.enable=true` is set later.

Consolidating diskless topics require `remote.log.copy.disable=false` because WAL pruning requires remote-storage confirmation. Config validation rejects any topic that sets it to `true`. Before you enable consolidation, set this config to `false` on every existing diskless topic.

### Consolidation fetcher tuning

| Config                                                        | Default                     | Meaning                                                                                                                    |
| ------------------------------------------------------------- | --------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `diskless.consolidation.num.fetchers`                         | `1`                         | Number of consolidation fetcher threads (parallelism, independent of `num.replica.fetchers`).                              |
| `diskless.consolidation.fetch.max.bytes`                      | `10 MiB`                    | Max bytes per partition per fetch iteration. Larger values reduce control-plane query frequency.                           |
| `diskless.consolidation.fetch.response.max.bytes`             | `64 MiB`                    | Max total bytes accepted across all partitions in one fetch response.                                                      |
| `diskless.consolidation.fetch.min.bytes`                      | `8 MiB`                     | Min bytes to wait for before returning.                                                                                    |
| `diskless.consolidation.fetch.max.wait.ms`                    | `1000`                      | Max time to wait for `minBytes` when there is little new data.                                                             |
| `diskless.consolidation.fetch.metadata.thread.pool.size`      | `4`                         | Thread pool for control-plane (batch coordinate) queries.                                                                  |
| `diskless.consolidation.fetch.data.thread.pool.size`          | `8`                         | Thread pool for object-storage data fetches (also reused by the cold path).                                                |
| `diskless.consolidation.fetch.find.batches.max.per.partition` | `1024`                      | Max batch coordinates returned per partition per control-plane query (`0` removes the cap). Bounds control-plane scan and object fan-out on partitions of small batches. |
| `diskless.consolidation.fetch.rate.limit.bytes.per.second`    | `Long.MAX_VALUE` (disabled) | Max object-storage read bandwidth for consolidation across all fetcher threads. Dynamic; `0` pauses consolidation.         |
| `diskless.consolidation.fetch.lagging.request.rate.limit`     | `0` (unlimited)             | Max cold-path request rate (requests/sec) as a safety valve.                                                               |
| `inkless.consolidation.cleanup.interval.ms`                   | `60000` (1 min)             | Steady-state per-partition WAL prune interval on each partition leader (spread across the interval with random delay, and reschedules on the next tick for capped backlogs). |
| `inkless.consolidation.cleanup.max.batches.per.request`       | `2000`                      | Maximum batches the WAL pruner deletes per partition per attempt. `0` means no cap.                                       |

### Cross-tier log start offset

| Config                                               | Default | Meaning                                                                           |
| ---------------------------------------------------- | ------- | --------------------------------------------------------------------------------- |
| `inkless.consume.cross.tier.log.start.cache.enabled` | `true`  | Enable the read-/write-through cross-tier earliest-offset cache.                  |
| `inkless.consume.cross.tier.log.start.cache.ttl.ms`  | `10000` | Per-entry TTL; bounds how quickly a retention advance becomes visible off-leader. |
| `inkless.cross.tier.log.start.report.interval.ms`    | `1000`  | How often the broker flushes reports buffered through `CrossTierLogStartReporter.enqueue`, which production doesn't call. The leader reports synchronously. |

## Metrics

The broker registers consolidation metrics under the `io.aiven.inkless.consolidation` group and prune totals under the `io.aiven.inkless.delete` group. The auto-generated reference is in [metrics.rst](metrics.rst).

| MBean                                                           | Attribute                                                   | Meaning                                                                                                                                                                                    |
| --------------------------------------------------------------- | ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `io.aiven.inkless.consolidation:type=ConsolidationMetrics`      | `ConsolidationTotalLag`                                     | `disklessLEO - remoteLogEndOffset` (full pipeline: diskless to remote). Broker aggregate; per-partition gauges tagged with `topic`/`partition`. Only updated when remote storage is active. |
|                                                                 | `ConsolidationLocalLag`                                     | `disklessLEO - localLogEndOffset` (first hop: diskless to local).                                                                                                                          |
|                                                                 | `ConsolidationRegisteredPartitions`                         | Broker-level count of partitions registered for consolidation on this broker.                                                                                                              |
|                                                                 | `ConsolidationLocalLaggingPartitions` / `ConsolidationLocalLaggingTopics` | Broker-level counts of partitions and distinct topics with `ConsolidationLocalLag > 0`. Newly registered or re-armed partitions start at 0 until their first fetch completes.              |
|                                                                 | `ConsolidationTotalLaggingPartitions` / `ConsolidationTotalLaggingTopics` | Broker-level counts of partitions and distinct topics with `ConsolidationTotalLag > 0`. Same initial-zero behavior. Only includes partitions where remote storage is active.               |
|                                                                 | `ConsolidationLocalLagMax` / `ConsolidationTotalLagMax`     | Broker-level maximum `ConsolidationLocalLag` and `ConsolidationTotalLag` across registered partitions on this broker (0 when none lag). Separates one stuck partition from uniform live-tail lag. |
|                                                                 | `ConsolidationLocalLagMaxAgeMs`                             | Broker-level maximum age in milliseconds (`max(0, now - lastAppendedMaxTimestamp)`) across partitions with `ConsolidationLocalLag > 0` (0 when caught up). Uses each batch's `maxTimestamp`, which is producer `CreateTime` on `CreateTime` topics: historical or behind-clock producer timestamps inflate the reported age, and future timestamps clamp to 0 until the broker clock catches up. When an empty lagging fetch arrives with no prior lagging timestamp, the gauge seeds with broker `now` and measures elapsed wait time until records append. Grows while a lagging partition stalls. |
|                                                                 | `ConsolidationDeletableMessages`                            | Messages already in remote storage, eligible for WAL pruning (`remoteLogEndOffset - localLogStartOffset`).                                                                                 |
|                                                                 | `ConsolidationRemotePrefixUnknown`                          | 1 while a WAL-gap fetch is waiting on RLMM to decide `OFFSET_MOVED` vs never-tiered `OFFSET_OUT_OF_RANGE`, or backing off because RLMM has no readable coverage while the fetch is below the seal or the cross-tier earliest offset is still below the diskless start (including a transient wait up to `inkless.consume.cross.tier.log.start.cache.ttl.ms` after pure-diskless WAL pruning). Resets to 0 once decided. Broker aggregate is the count of waiting partitions. A leadership transition or fetcher re-arm can dip the gauge to 0 while the partition is still waiting. The next backed-off fetch restores 1. Register, fetcher removal, and unregister bump a generation. The counter persists past unregister, preventing re-registration from reusing an in-flight fetch's token. `buildFetch` captures that generation under the fetcher `partitionMapLock` and `fetch` passes it into overlay processing so a bump after `buildFetch` runs can't restore the latch. Alert on a sustained non-zero value beyond `__remote_log_metadata` catch-up and `inkless.consume.cross.tier.log.start.cache.ttl.ms`, not on the instantaneous reading. |
|                                                                 | `ConsolidationTierRebuildRequests`                          | Times the consolidation fetcher on this broker got `OFFSET_MOVED_TO_TIERED_STORAGE`, which starts a tier state rebuild. A WAL prune can move the WAL start past a lagging replica again. The count then rises once per remote segment. A rebuild that fails and retries counts again: check the fetcher log for `Could not build remote log auxiliary state` or `Error building remote log auxiliary state` before you change the prune settings. The count resets when the broker stops the replica. Broker aggregate. Per-partition gauges have `topic` and `partition` tags. |
| `io.aiven.inkless.consolidation:type=ConsolidationFetchMetrics` | `RecentDataRequestRate` / `LaggingConsumerRequestRate`      | Hot-path (cache-hit) vs cold-path (object-storage) consolidation fetch rates.                                                                                                              |
| `io.aiven.inkless.delete:type=CrossTierLogStartReporter`        | `PartitionsReported` / `ReportErrors` / `PendingPartitions` | Cross-tier log start offset reporting to the control plane. `PendingPartitions` counts only `enqueue` reports, so it stays 0 in production.                                                  |
| `io.aiven.inkless.delete:type=ConsolidatedDisklessLogPruner`   | `ConsolidationPruneTotalTime` / `ConsolidationPruneTotalBatchesDeleted` / `ConsolidationPruneTotalBytesDeleted` / `ConsolidationPruneErrorRate` | Per-tick prune duration in milliseconds (recorded on non-empty ticks) and cumulative batches and bytes deleted. These totals update only after a tick completes without an exception. `ConsolidationPruneErrorRate` counts ticks that fail with an exception. When the control plane is unavailable, that tick doesn't increment the counter. |
| `io.aiven.inkless.cache:type=CrossTierLogStartCache`            | `CacheHits` / `CacheMisses` / `CacheSize`                   | Cross-tier earliest-offset cache.                                                                                                                                                          |
| `kafka.server:type=ReplicaManager`                              | `ConsolidationDeferredPrefixFetchRate`                      | Consumer fetches answered with `OFFSET_NOT_AVAILABLE` while this replica can't read the prefix yet. A rate over zero for longer than a rebuild takes points at a replica that doesn't recover. The rate drops to zero when consumers stop reading. |
|                                                                 | `ConsolidationDeferredListOffsetsRate`                      | Timestamp `ListOffsets` lookups answered with `OFFSET_NOT_AVAILABLE` (`LEADER_NOT_AVAILABLE` before version 5) because the local log of this replica ends before the diskless log, or its high watermark is before the diskless log on a client lookup. A rate over zero for longer than a rebuild takes points at a replica that doesn't recover. Errors from the control plane don't count. |
| controller                                                      | `DisklessWithoutRemoteStorageCount`                         | Diskless topics where `remote.storage.enable` is `false` or unset, including born-diskless topics that never enter the `Failed` reconciler state.                                            |

Consolidation fetchers report first-hop lag through `ConsolidationLocalLag`. They do not contribute to Kafka's generic `kafka.server:type=FetcherLagMetrics,name=ConsumerLag` metric, so replica catch-up dashboards that sum that metric exclude consolidation backlog.

## Compatibility

- **Produce / consume / replication**: Standard Kafka client APIs. A consolidated topic behaves like a tiered topic for clients.
- **ListOffsets**: `EARLIEST` returns the cross-tier earliest offset (remote + local). `EARLIEST_LOCAL` and `LATEST_TIERED` return the local log start and the highest tiered offset of the broker that receives the request. `LATEST` works as usual. A lookup by timestamp on a replica that hasn't rebuilt its tier state gets the retriable `OFFSET_NOT_AVAILABLE` (see [Remote reads after WAL prune](#remote-reads-after-wal-prune)).
- **OffsetsForLeaderEpoch**: the broker supports it for switched partitions via the diskless leader epoch mapping. Epochs below the diskless leader epoch map to the seal. The diskless leader epoch and greater epochs map to the diskless LEO. Follower divergence truncation uses this answer. For a consumer, the local classic log answers epochs below `initialDisklessLeaderEpoch`, and that epoch and later ones map to the diskless LEO.
- **DeleteRecords**: the broker supports it for hybrid (switched) partitions from phase 2 of the switch on. It rejects the request with `INVALID_REQUEST` while the switch of the partition is pending or in phase 1. For more information, see [Additional Behavior](CLASSIC_TO_DISKLESS_SWITCH.md#additional-behavior).
  - *Known limitation (authorization).* With an authorizer active, `DeleteRecords` on a switched or consolidating partition requires the broker's inter-broker principal to have `DELETE` permission on the topic when the request arrives at a follower. Clients without an AZ receive the controller leader directly, while for AZ-aware clients `InklessTopicMetadataTransformer` advertises a same-AZ replica (often a follower) as the client-facing leader. The receiving broker forwards the leader-only leg to the real KRaft leader over the inter-broker listener (`DisklessDeleteRecordsForwarder`) as a plain `DeleteRecords`, which the leader authorizes against the forwarding broker's principal, not the original client's. If the broker principal lacks `DELETE` on the topic, the leader rejects the forwarded leg with `TOPIC_AUTHORIZATION_FAILED` and the operation fails. Deployments where the inter-broker principal is a super-user (the common case) don't hit this issue. Inkless accepts this limitation for now. The proper fix wraps the forwarded request in a KIP-590 envelope so the leader re-authorizes against the original client principal. That fix requires API work to accept `Envelope` requests on the broker inter-broker listener (today only the controller listener accepts them) and to add a broker-side envelope handler. That work remains deferred.
- **Transactions**: Transactional offset commits are allowed for diskless sources. Abort markers are preserved for the local portion of a consolidating partition. Transactions that span the consolidation boundary into the diskless portion are not supported: the broker logs a warning and those offsets have no abort markers.
- **Unclean leader election**: Disabled on classic-to-diskless switch (KC-129).

## Testing

Unit tests cover the feature. They include `DeleteRecords` into a switched topic's tiered classic prefix `[0, seal)`, and size-based reclaim via `retention.bytes` on the `RemoteLogManager` whole-log path.

Integration tests cover produce and consume on consolidating topics, reads that cross the local/diskless boundary, concurrent produce during consolidation, a classic-to-diskless-to-consolidated switch, and reassignment that resumes consolidation on a new broker without data loss.

System tests (ducktape) cover consolidating born-diskless topics and switched topics. To run them, see [SYSTEM_TESTS.md](SYSTEM_TESTS.md). They cover the following:

- The pipeline: the WAL drains into the local log and then to remote storage, the WAL is pruned, and every acked record is still consumable. Consolidation JMX gauges are asserted along the way.
- Durability after local loss: once the prefix is remote-only, wiping every partition directory and restarting still serves the full log from remote storage, including a switched topic whose offset 0 was written under a classic epoch.
- Object-store and control-plane outages during produce: the cluster doesn't lose an acked record. After recovery, lag drains and pruning resumes.
- Cross-tier reclaim via `retention.ms`: after the early prefix is remote-only and the topic earliest is still `0`, reclaim advances that earliest, leaves a contiguous surviving tail, and deletes the reclaimed remote objects.

## Related documents

- [FEATURES.md](FEATURES.md#managed-replicas): Managed replicas, the replica-assignment piece of TS unification.
- [CLASSIC_TO_DISKLESS_SWITCH.md](CLASSIC_TO_DISKLESS_SWITCH.md): The classic-to-diskless migration that produces a consolidating topic. Sets `diskless.enable` and `remote.storage.enable` atomically.
- [ARCHITECTURE.md](ARCHITECTURE.md), [GLOSSARY.md](GLOSSARY.md).
