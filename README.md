
# README

**Group ID:** G23 (Aqua) or G22 (Ivory)
**Verification Code:** C84DFCCF90EF99D769081A3140524A52

## Run Command
```bash
./start.sh server remote 80 "-Xmx512m" upload/server.jar ""  
```
upload/server.jar was copied into A9.jar

## Brief Description
Implemented a distributed key-value store with an epidemic membership protocol for failure detection and gossip dissemination across a 30-node cluster. Nodes maintain a consistent hash ring with 32 virtual nodes per physical node and use three-hop routing for inter-node request forwarding.
To maximize throughput, the server binds 8 receiving sockets to the same port via SO_REUSEPORT and maintains a pool of 4 sending sockets, allowing both client-facing and inter-node traffic to share the same port without contention.
Key migration is push-based: when a node detects a peer rejoining the cluster, it computes the affected hash ranges and pushes the relevant keys to the recovering node over TCP. A connection pool controls concurrency on the sender side, and a CRC32 checksum ensure correctness.

## Files
- **Compiled jar:** `A9.jar`
- **Servers list:** `servers.txt`
- **Log file:** `A9-2026-03-10-21-21-28.log`

## Location of System.exit(0)

- src/main/java/com/g23/CPEN431/A9/KVStore.java line 280
```

