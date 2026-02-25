
# README

**Group ID:** G23  
**Verification Code:** B007671A005A268466A3A2A1E6A950E6

## Run Command
```bash
./start.sh server remote 20 "-Xmx64m" upload/server.jar ""
```
using the terraform script
but
also
./start_cluster.sh with a nodes.txt that has localhost for all hosts when testing locally

## Brief Description
Distributed key-value store with epidemic membership protocol using SWIM-based (ALIVE, SUSPECT, DEAD) failure detection and gossip dissemination across a 20-node cluster.
Used three hop routing for node to node forwarding, a consistent hashmap ring with 32 vnodes per physical node.

## Files
- **Compiled jar:** `A7.jar`
- **Servers list:** `servers.txt`
- **Log file:** `A7-2026-02-23-22-07-16.log`

## Location of System.exit(0)

- src/main/java/com/g23/CPEN431/A7/KVStore.java line 373
```

