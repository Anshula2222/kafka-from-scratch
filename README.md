# Kafka From Scratch

A distributed, fault-tolerant append-only log and message broker implemented from scratch in **Java 21** using TCP sockets and a custom binary protocol.

Built to explore the core internals of Apache Kafka and Raft-style consensus: crash-safe WAL storage, quorum replication, high-watermark read safety, automatic leader failover, and consumer group coordination.

---

## Architecture

```text
  Producer / BatchProducer / Consumer / BatchConsumer / GroupConsumer
                                │
                    METADATA + leader retry (ClusterClient)
                                ▼
                   ┌─────────────────────────┐
                   │   Leader Broker (TCP)   │
                   │  • CrashSafeLog (WAL)   │
                   │  • High Watermark       │
                   │  • Group Coordinator    │
                   │  • __consumer_offsets   │
                   └──────┬───────────┬──────┘
         REPLICATE_BATCH  │           │  REPLICATE_BATCH
         + HEARTBEAT      ▼           ▼  + HEARTBEAT
               ┌──────────────┐   ┌──────────────┐
               │  Follower 1  │   │  Follower 2  │
               │ CrashSafeLog │   │ CrashSafeLog │
               └──────────────┘   └──────────────┘
```

---

## Key Features

- **Crash-Safe Binary Log (`CrashSafeLog`, `LogManager`)**
  - Custom binary batch record format with `KFS2` magic headers, per-message `CRC32` checksums, `CMIT` commit markers, and `fsync` (`FileDescriptor.sync()`).
  - Startup crash recovery validates headers, payload checksums, and commit markers, truncating incomplete or corrupted tails.
  - Sparse in-memory `TreeMap` offset index (`INDEX_INTERVAL = 4`) for fast `FETCH` and `FETCH_BATCH` seeks across topics and partitions.
  - Per-broker isolated storage directories (`data-v2/broker-<id>/<topic>/partition-<p>.log`) and batch-preserving tail truncation (`truncateFrom`).

- **Quorum Replication & Catch-Up (`BrokerServer`, `ReplicationClient`)**
  - Leader replicates single messages and batches synchronously (`REPLICATE` / `REPLICATE_BATCH`) and requires a strict majority quorum (`totalNodes / 2` follower acks + leader).
  - Per-partition **High Watermark** ensures `FETCH` and `FETCH_BATCH` on the leader never expose uncommitted records when quorum is lost.
  - Automatic follower catch-up streams missing ranges on `REPLICA_GAP`, and previous-offset `CRC32` verification detects and truncates divergent uncommitted tails after leader changes.

- **Leader Election & Client Failover (`BrokerServer`, `ClusterPeer`, `ClusterClient`)**
  - Raft-inspired leader election using randomized election timeouts (`350–650 ms`), periodic heartbeats (`100 ms`), term-numbered `VOTE_REQUEST`s, and log-completeness checks.
  - Clients query `METADATA` across bootstrap brokers and automatically retry against the newly elected leader during failover.

- **Consumer Groups & Replicated Offsets (`ConsumerGroupCoordinator`, `OffsetStore`, `GroupConsumer`)**
  - Coordinates `JOIN_GROUP`, `GROUP_HEARTBEAT`, and `LEAVE_GROUP` with deterministic partition assignment and automatic rebalancing on member joins, graceful leaves, and session timeouts (`-Dbroker.groupSessionTimeoutMs`, default `5000 ms`).
  - Persists committed offsets (`COMMIT_OFFSET` / `FETCH_OFFSET`) into a replicated internal `__consumer_offsets` log so consumer progress survives restarts and leader failovers.

---

## Project Structure

```text
app/src/main/java/org/example/
├── App.java                              # Broker entrypoint (reads system properties via BrokerConfig)
├── broker/
│   ├── BrokerServer.java                 # TCP server, command dispatch, election loop, replication, HW
│   ├── ConsumerGroupCoordinator.java     # Group membership, generations, rebalancing, session timeouts
│   └── OffsetStore.java                  # Replicated __consumer_offsets persistence & replay cache
├── storage/
│   ├── CrashSafeLog.java                 # Checksummed batch WAL, sparse index, recovery & truncation
│   ├── LogManager.java                   # Per-broker topic/partition log lifecycle & startup discovery
│   └── AppendOnlyLog.java                # Initial append-only log implementation
├── replication/
│   ├── BrokerConfig.java                 # Broker ID, port, peer topology, static/election config
│   ├── ClusterPeer.java                  # <id>@<host>:<port> cluster peer definition
│   ├── ReplicationClient.java            # Inter-broker RPCs (REPLICATE*, VOTE_REQUEST, HEARTBEAT, METADATA)
│   └── ClusterClient.java                # Client-side leader discovery, retries, and group/offset APIs
├── producer/
│   ├── Producer.java                     # Single-message CLI producer
│   └── BatchProducer.java                # Batch CLI producer
└── consumer/
    ├── Consumer.java                     # Single-message CLI consumer
    ├── BatchConsumer.java                # Batch CLI consumer
    └── GroupConsumer.java                # Auto-rebalancing group consumer with offset commits

app/src/test/java/org/example/
├── storage/CrashSafeLogTest.java
├── replication/ReplicationIntegrationTest.java
├── replication/LeaderElectionIntegrationTest.java
└── consumer/ConsumerGroupIntegrationTest.java
```

---

## Wire Protocol Commands

| Category | Commands |
|---|---|
| **Data Plane** | `PRODUCE`, `PRODUCE_BATCH`, `FETCH`, `FETCH_BATCH` |
| **Replication & Consensus** | `REPLICATE`, `REPLICATE_BATCH`, `VOTE_REQUEST`, `HEARTBEAT`, `METADATA` |
| **Consumer Groups & Offsets** | `JOIN_GROUP`, `GROUP_HEARTBEAT`, `LEAVE_GROUP`, `COMMIT_OFFSET`, `FETCH_OFFSET` |

---

## Getting Started

### Prerequisites
- **Java 21+**
- Included Gradle Wrapper (`./gradlew`)

### 1. Build & Run Tests

```zsh
./gradlew test
```

The test suite covers:
- Partial-write crash recovery, batch replica idempotency, and divergent-tail truncation (`CrashSafeLogTest`)
- Quorum replication, follower write rejection, catch-up after restart, and high-watermark protection (`ReplicationIntegrationTest`)
- Multi-broker leader election, client failover routing, and old-leader tail reconciliation (`LeaderElectionIntegrationTest`)
- Consumer group offset resumption, partition rebalancing on leave/timeout, and offset survival across leader failover (`ConsumerGroupIntegrationTest`)

### 2. Run a 3-Broker Cluster with Leader Election

Compile the main classes first:

```zsh
./gradlew :app:classes
```

Start 3 brokers in separate terminals (passing `-D` properties directly to `java` so each JVM receives its broker identity and peer list):

```zsh
# Terminal 1 — Broker 1
java -Dbroker.id=1 -Dbroker.port=9092 \
  -Dbroker.peers=1@localhost:9092,2@localhost:9093,3@localhost:9094 \
  -cp app/build/classes/java/main org.example.App

# Terminal 2 — Broker 2
java -Dbroker.id=2 -Dbroker.port=9093 \
  -Dbroker.peers=1@localhost:9092,2@localhost:9093,3@localhost:9094 \
  -cp app/build/classes/java/main org.example.App

# Terminal 3 — Broker 3
java -Dbroker.id=3 -Dbroker.port=9094 \
  -Dbroker.peers=1@localhost:9092,2@localhost:9093,3@localhost:9094 \
  -cp app/build/classes/java/main org.example.App
```

One broker will print `Broker <id> elected LEADER for term 1`.

### 3. Produce & Consume Messages

In another terminal, produce and fetch using the CLI clients (they automatically discover the active leader via `localhost:9092,localhost:9093,localhost:9094`):

```zsh
# Single message produce & fetch
./gradlew :app:run -PmainClass=org.example.producer.Producer --args="orders 0 hello-kafka"
./gradlew :app:run -PmainClass=org.example.consumer.Consumer --args="orders 0 0"

# Batch produce & fetch
./gradlew :app:run -PmainClass=org.example.producer.BatchProducer --args="orders 1 5"
./gradlew :app:run -PmainClass=org.example.consumer.BatchConsumer --args="orders 1 0 10"
```

### 4. Run a Consumer Group

Start two `GroupConsumer` instances in separate terminals under the same group (`analytics`) and topic (`orders`):

```zsh
./gradlew :app:run -PmainClass=org.example.consumer.GroupConsumer --args="analytics orders c1"
./gradlew :app:run -PmainClass=org.example.consumer.GroupConsumer --args="analytics orders c2"
```

Each consumer is assigned one partition (`0` or `1`), commits offsets to `__consumer_offsets` as batches are processed, and automatically rebalances if a member joins, leaves, crashes, or if the leader fails over.
