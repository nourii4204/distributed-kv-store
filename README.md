# Distributed Key-Value Store on AWS

High-performance distributed key-value store built for fault tolerance, horizontal scalability, and cloud deployment.

## Why This Project Matters
- Scaled throughput from **~90K to ~200K requests/second** through profiling and targeted performance tuning.
- Designed for **replication and fault tolerance** under node failures and unstable network conditions.
- Deployed across **AWS EC2 instances** with **Terraform-based infrastructure** for repeatable provisioning.
- Validated resilience under **latency and packet loss** to surface failure modes and harden recovery behavior.

## What I Built
- **Storage + API layer:** UDP-based request/response server with protobuf messaging.
- **Data distribution:** Consistent hashing ring with virtual nodes for balanced partitioning.
- **Replication + recovery:** Replica management and key migration to maintain availability during membership changes.
- **Failure detection:** Epidemic (gossip-style) membership protocol for liveness and cluster convergence.
- **Performance systems:** Socket-level concurrency, request caching, and routing optimizations to maximize throughput.

## System Design Highlights
- 40-node deployment model with gossip dissemination for membership updates.
- Three-hop inter-node forwarding/routing for distributed request handling.
- Push-based key migration to recover data ownership when nodes rejoin.
- Connection pooling and checksum validation for safer data transfer.

## Tech Stack
- **Language:** Java (JDK 21)
- **Build:** Maven
- **Serialization:** Protocol Buffers
- **Cloud:** AWS EC2
- **Infrastructure as Code:** Terraform

## Repository Layout
- `src/main/java/com/g23/distributedkv/`: core distributed systems implementation
- `src/main/proto/`: protobuf contracts
- `Tests/`: consistency and behavior tests
- `artifacts/`: generated jars and logs from evaluation runs
- `servers.txt`: cluster host configuration

## Run Locally
```bash
mvn clean package
java -cp target/distributed-kv-store-1.0-SNAPSHOT-jar-with-dependencies.jar com.g23.distributedkv.KVServer
```

