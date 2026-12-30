
# Inkless Architecture
```mermaid
---
title: High Level
---
flowchart LR
    subgraph ClientsA[Client Applications]
        Producer[Producer]
        Consumer[Consumer]
    end
    subgraph Service[Broker]
        Writer[Writer]
        Reader[Reader]
        ObjectCache[Object Cache]
    end
    subgraph Cloud[Object Storage]
        ObjectStorage[Object Storage]
    end
    subgraph Metadata[Batch Coordinate Storage]
        BatchIndex[SQL Database]
    end
    Producer == ProduceRequest ==> Writer ==> ObjectStorage & ObjectCache
    Reader -- FindBatches --> BatchIndex
    ObjectStorage & ObjectCache ==> Reader == FetchRequest ==> Consumer
    Writer -- CommitBatches --> BatchIndex
```
Data from ProduceRequests is written to object storage without assigning offsets.
Multiple ProduceRequests from multiple clients may be combined together into a single object to reduce the number of object writes.
The batch metadata (topic, partition, etc.) and location of the data (object ID & extent) are sent to a SQL database to be committed in a linear order.
The data is opportunistically cached by the writer.

Consumer FetchRequests are served by querying the SQL database to find upcoming batch metadata for the requested partitions. 
Data is first queried from the Object Cache, and will be returned if it was requested recently by another Consumer.
If the cache misses, the object is read from object storage and then populated in the cache.
Offsets for the returned data are inserted from the batch metadata. 

A background job in the brokers processes recently added objects, and merges multiple objects together into larger objects.
This improves the locality of data in each partition and reduces read amplification caused when multiple partitions are stored together.

# Deployment Model & Data Flow
```mermaid
---
title: Deployment Model & Data Flow
---
flowchart LR
    subgraph AZ0[Zone 0]
        Producer[Producer]
        Broker00[Broker-0]
    end
    subgraph AZ1[Zone 1]
        Consumer[Consumer]
        Broker10[Broker-1]
    end
    ObjectStorage[Object Storage]
    BatchIndex[SQL Database]
    
    Producer ==> Broker00 == PUT ==> ObjectStorage
    Broker00 -- CommitBatches --> BatchIndex
    
    ObjectStorage == GET ==> Broker10 ==> Consumer
    BatchIndex -- FindBatches --> Broker10
```

Inkless is designed to be deployed in a non-uniform network environment, where there is a cost incentive for keeping data transfers local.
A single cluster which is deployed in multiple zones may produce in one zone and consume in another, while:

* Preserving global order consistency
* Durably storing data and metadata
* Avoiding cross-zone data transfers
* Serving multiple consumers at a low marginal cost

# Caching
```mermaid
---
title: Multi-Rack Zone Topology
---
flowchart TB
    subgraph AZ0[Zone 0]
        Broker00[Broker-0<br/>Local Cache]
        Broker01[Broker-1<br/>Local Cache]
        Clients0[Clients]
    end
    subgraph AZ1[Zone 1]
        Broker10[Broker-2<br/>Local Cache]
        Broker11[Broker-3<br/>Local Cache]
        Clients1[Clients]
    end
    subgraph AZ2[Zone 2]
        Broker20[Broker-4<br/>Local Cache]
        Broker21[Broker-5<br/>Local Cache]
        Clients2[Clients]
    end
    ObjectStorage[Object Storage]
    Broker00 & Broker01 <== Object Requests ==> ObjectStorage
    Broker10 & Broker11 <== Object Requests ==> ObjectStorage
    Broker20 & Broker21 <== Object Requests ==> ObjectStorage
    Broker00 & Broker01 <== Kafka Requests ==> Clients0
    Broker10 & Broker11 <== Kafka Requests ==> Clients1
    Broker20 & Broker21 <== Kafka Requests ==> Clients2
```

Each broker maintains its own **local in-memory cache (Caffeine)**. Cache locality is achieved through:

1. **AZ-aware metadata routing**: Clients configured with `diskless_az` in their `client.id` receive metadata directing them to brokers in their AZ
2. **Deterministic partition assignment**: A partition always maps to the same broker within an AZ (via hash), ensuring consistent cache hits

This approach provides per-AZ cache locality without inter-broker cache coordination overhead. Cached data is not shared between brokers or across racks.

```mermaid
---
title: Producer Write Caching
---
flowchart LR
    subgraph AZ0[Zone 0]
        Broker00[Broker-0<br/>Local Cache]
        Producer00[Producer-0]
        Consumer00[Consumer-0]
    end
    ObjectStorage[Object Storage]

    Producer00 == Produce ==> Broker00
    Broker00 == Fetch ==> Consumer00
    Broker00 == PUT =====> ObjectStorage
```

Data written by producers is stored in the broker's local cache.
Consumers routed to the same broker (via deterministic partition assignment) can fetch from this cache without requiring object storage reads.

```mermaid
---
title: Consumer Caching
---
flowchart LR
    subgraph AZ0[Zone 0]
        Broker00[Broker-0<br/>Local Cache]
        Consumer00[Consumer-0]
        Consumer01[Consumer-1]
    end
    ObjectStorage[Object Storage]

    Broker00 == Fetch ====> Consumer00
    Broker00 == Fetch ====> Consumer01
    ObjectStorage == GET ==> Broker00
```

When object data is necessary to serve a request, the broker first checks its local cache.
If a cache miss occurs (Consumer-0's first request for that data), the broker fetches from object storage and populates its local cache.
Subsequent requests for the same data (Consumer-1) are served from the local cache with lower latency.

# Taking the control plane out of service

`inkless.control.plane.connection.string` is a cluster-wide broker config that you can change at runtime. Set it
to an empty value to take the control plane out of service:

```bash
kafka-configs.sh --bootstrap-server localhost:9092 --alter \
  --entity-type brokers --entity-default \
  --add-config inkless.control.plane.connection.string=
```

Every broker retires its connection pool and fails diskless produce and fetch with
`KAFKA_STORAGE_ERROR`, a retriable error, without waiting for a connection to time out.
Background diskless jobs skip their ticks. Classic topics are unaffected. Set the config
back to a valid connection string. After a restore, it may point at a different host.
Pointing to a database in a different state, such as one restored from a backup, isn't
fully supported.
Each broker then rebuilds the pool in the background. You don't need to restart brokers.

Rebuilding runs on a background thread, never on a thread serving a request: it applies
schema migration and opens connection pools, which against a sick database takes longer
than any client is willing to wait. Calls that arrive before the new pool is ready keep
failing with `KAFKA_STORAGE_ERROR` rather than queueing behind it, so a database that
accepts connections and then stops answering cannot stall the broker's request threads.
`inkless.control.plane.migration.timeout.ms` bounds how long migration may spend waiting,
including on the advisory lock another broker holds while it migrates.

At startup the broker waits for that first build to finish before it serves any request,
so nothing races it. The wait is bounded, and an unconfigured or unreachable control plane
ends it early rather than holding up startup.

A rebuild that fails because the database is unreachable is retried under a backoff, so a
dead database is not re-dialed once per request. One that fails because the connection
string is empty is not retried at all: the answer would be the same until the config
changes again.

Set the value to empty rather than deleting the override. Deleting it restores the address
from `server.properties`, which is a working connection string.

The `read.` and `write.` connection strings, `inkless.control.plane.read.connection.string`
and `inkless.control.plane.write.connection.string`, can also change at runtime.
Credentials are not, because otherwise they would be written to the metadata log in plaintext.

The `ControlPlaneAvailability` metric reports `1` while the control plane is available and
`0` while it isn't. `ControlPlaneGatedCallRate` counts the calls rejected without
contacting it.

# Diskless produce during a control-plane outage

The broker acknowledges a diskless write only after it commits the write's file to the
control plane, so diskless produce requests wait or fail while the control-plane database is
down. Classic topics keep working.

## Client behavior

- **Retriable errors.** A failed commit or an open commit circuit breaker returns
  `KAFKA_STORAGE_ERROR`. A full commit backlog returns `NOT_ENOUGH_REPLICAS`. Clients retry
  until `delivery.timeout.ms`.
- **Timed-out sends that still commit.** The client retries a request that takes longer than
  its timeout, but the broker keeps the original and commits it once the database answers. A
  non-idempotent producer then writes a duplicate. With idempotence enabled, the control plane
  detects the retry as a duplicate batch and stores it once. The Java client times out after
  `request.timeout.ms` and enables idempotence by default. librdkafka times out after
  `socket.timeout.ms`, sends `request.timeout.ms` only to the broker, and needs
  `enable.idempotence=true`.
- **Classic sends from a shared producer.** Each produce request gets one response, after
  every partition in it completes, so a producer that writes to both diskless and classic
  topics sees its classic sends wait too. Give each kind its own producer.

## Broker safeguards

| Failure | Mechanism | Config, under `inkless.` (default) |
| --- | --- | --- |
| The database refuses connections, such as a stopped primary. | The commit circuit breaker opens after consecutive connectivity failures and refuses diskless produce before uploading anything. A `SELECT 1` probe closes it. Without it, failed commits leave uploaded objects that nothing deletes. | `control.plane.commit.circuit.breaker.failure.threshold` (3), `control.plane.commit.circuit.breaker.probe.interval.ms` (1000) |
| The database accepts connections but stops answering. | The commit backlog limit refuses new requests once enough uploaded files wait for their commit, which also reduces the duplicates that client retries create. | `produce.commit.backlog.max.files` (16) |
| The database host vanishes without closing connections. | TCP keepalive on control-plane connections detects the dead peer after about 25 seconds of silence. | Not configurable |

Setting `failure.threshold` or `max.files` to `0` disables that mechanism.

## Metrics

- `CommitCircuitOpen` on `PostgresControlPlane`: `1` while the commit circuit breaker is open.
- `CommitCircuitRejectionRate` and `BacklogRejectionRate` on `WriterMetrics`: running counts
  of produce requests refused by the breaker and by the backlog limit. Despite the names, they
  only grow, so graph their rate of change.
- `CommitBacklogFiles` on `FileCommitter`: uploaded files waiting for their commit. It stays
  at one or two while commits keep up.

## Limits

These mechanisms keep the broker responsive, reduce duplicates, and limit orphaned uploads.
They can't make a stalled database commit sooner. If the database holds commits back while it
retires a standby during maintenance, diskless writes wait until it recovers.
