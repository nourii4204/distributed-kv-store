//package com.g23.CPEN431.A11;
//
//
//import com.google.common.hash.HashFunction;
//import com.google.common.hash.Hashing;
//import java.nio.charset.StandardCharsets;
//import java.util.ArrayList;
//import java.util.LinkedHashSet;
//import java.util.List;
//import java.util.Map;
//import java.util.Set;
//import java.util.TreeMap;
//
///**
// * Consistent Hash Ring using MurmurHash3 for distributed key-value store
// * AI was used in implementation
// */
//public class ConsistentHashRing {
//
//    // Ring: hash position -> node ID (e.g., "localhost:5000")
//    private final TreeMap<Integer, String> ring;
//
//    // MurmurHash3 32-bit function (fast, good distribution)
//    private final HashFunction hashFunction;
//
//    private String myAddress;
//
//    public ConsistentHashRing(String myAddress) {
//        this.ring = new TreeMap<>();
//        this.hashFunction = Hashing.murmur3_32_fixed();
//        this.myAddress = myAddress;
//    }
//
////    /**
////     * Add a node to the ring
////     * @param nodeId format: "host:port" (e.g., "localhost:5000")
////     */
////    public synchronized void addNode(String nodeId) {
////        int position = hash(nodeId);
////        ring.put(position, nodeId);
////        System.out.println("[HashRing] Added node " + nodeId + " at position " + position);
////    }
//    //reduced from 32 to 150
//    private static final int VNODES_PER_NODE = 32;
//
//    public void addNode(String physicalNode) {
//        // Create 150 virtual nodes for this physical node
//        for (int i = 0; i < VNODES_PER_NODE; i++) {
//            String vnodeName = physicalNode + "#vnode" + i;
//            int vnodeHash = Hashing.murmur3_32_fixed()
//                    .hashString(vnodeName, StandardCharsets.UTF_8)
//                    .asInt();
//
//            // Key: vnode hash position
//            // Value: physical node address (same for all 150 vnodes)
//            ring.put(vnodeHash, physicalNode);
//        }
////        System.out.println("[HashRing] Added node " + physicalNode +
////                " with " + VNODES_PER_NODE + " virtual nodes");
//    }
//
//    //now for rejoins
//    public synchronized List<int[]> addNodeAndGetMigrationRanges(String physicalNode) {
//        List<int[]> ranges = new ArrayList<>();
//
//        for (int i = 0; i < VNODES_PER_NODE; i++) {
//            String vnodeName = physicalNode + "#vnode" + i;
//            int vnodeHash = Hashing.murmur3_32_fixed()
//                    .hashString(vnodeName, StandardCharsets.UTF_8)
//                    .asInt();
//
//            // Before inserting: am I the current successor for this position?
//            Map.Entry<Integer, String> successor = ring.ceilingEntry(vnodeHash);
//            if (successor == null) successor = ring.firstEntry();
//
//            if (successor != null && successor.getValue().equals(myAddress)) {
//                Map.Entry<Integer, String> pred = ring.lowerEntry(vnodeHash);
//                int predHash = (pred == null) ? ring.lastKey() : pred.getKey();
//                ranges.add(new int[]{predHash + 1, vnodeHash});
//            }
//
//            ring.put(vnodeHash, physicalNode);
//        }
//
//        return ranges;
//    }
//
////    public synchronized void removeNode(String nodeId) {
////        int position = hash(nodeId);
////        ring.remove(position);
////        System.out.println("[HashRing] Removed node " + nodeId + " from position " + position);
////    }
//
//    public synchronized void removeNode(String node) {
//        for (int i = 0; i < VNODES_PER_NODE; i++) {
//            String vnodeName = node + "#vnode" + i;
//            int vnodeHash = Hashing.murmur3_32_fixed()
//                    .hashString(vnodeName, StandardCharsets.UTF_8)
//                    .asInt();
//            ring.remove(vnodeHash);  // Remove all 150 vnodes
//        }
//
//    }
//
//    /**
//     * Find which node is responsible for a given key
//     * @param key the key to look up
//     * @return nodeId responsible for this key, or null if ring is empty
//     */
//    public synchronized String getResponsibleNode(String key) {
//        if (ring.isEmpty()) {
//            return null;
//        }
//
//
//        int keyHash = hash(key);
//
//        // Find first node with position >= keyHash
//        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
//
//        // If no node found, wrap around to first node on ring
//        if (entry == null) {
//            entry = ring.firstEntry();  // Wrap around
//        }
//
//        String responsibleNode = entry.getValue();
//        System.out.println("[HashRing] Key '" + key + "' (hash=" + keyHash + ") -> Node " + responsibleNode + " (pos=" + entry.getKey() + ")");
//
//        return responsibleNode;
//    }
//
//    /**
//     * Get responsible node using ByteString key (for protobuf integration)
//     */
//    public synchronized String getResponsibleNode(com.google.protobuf.ByteString key) {
//        return getResponsibleNode(key.toStringUtf8());
//    }
//
//    /**
//     * Hash function: MurmurHash3 32-bit
//     * Fast, non-cryptographic hash with excellent distribution
//     */
//    private int hash(String input) {
//        return hashFunction.hashString(input, StandardCharsets.UTF_8).asInt();
//    }
//
//    /**
//     * Get total number of nodes in the ring
//     */
//    public synchronized int size() {
//        return ring.size();
//    }
//
//    /**
//     * Check if ring contains a specific node
//     */
//    public synchronized boolean containsNode(String nodeId) {
//        return ring.containsValue(nodeId);
//    }
//
//    /**
//     * Debug: Print current ring state
//     */
//    public synchronized void printRing() {
//        System.out.println("\n===== Hash Ring State =====");
//        System.out.println("Hash function: MurmurHash3 32-bit");
//        System.out.println("Total nodes: " + ring.size());
//        System.out.println("Hash space: -2147483648 to 2147483647");
//        for (Map.Entry<Integer, String> entry : ring.entrySet()) {
//            System.out.printf("  Position %11d (0x%08X) -> %s%n",
//                    entry.getKey(),
//                    entry.getKey(),
//                    entry.getValue());
//        }
//        System.out.println("===========================\n");
//    }
//
//    /**
//     * Get responsible node for a key (byte array)
//     */
//    public synchronized String getNode(byte[] key) {
//        if (ring.isEmpty()) {
//            return null;
//        }
//
//        // Hash the BYTES directly, not a string conversion
//        int keyHash = hashFunction.hashBytes(key).asInt();
//
//        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
//
//        if (entry == null) {
//            entry = ring.firstEntry();
//        }
//
//        String responsibleNode = entry.getValue();
////        System.out.println("[HashRing] Key hash=" + keyHash +
////                " -> Node " + responsibleNode + " (pos=" + entry.getKey() + ")");
//
//        return responsibleNode;
//    }
//
//    public synchronized List<String> getReplicaNodes(byte[] key, int replicationFactor) {
//        List<String> replicas = new ArrayList<>();
//        if (ring.isEmpty() || replicationFactor <= 0) {
//            return replicas;
//        }
//
//        int keyHash = hashFunction.hashBytes(key).asInt();
//        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
//        if (entry == null) {
//            entry = ring.firstEntry();
//        }
//
//        Set<String> seen = new LinkedHashSet<>();
//        Map.Entry<Integer, String> current = entry;
//        while (current != null && seen.size() < replicationFactor) {
//            seen.add(current.getValue());
//            current = ring.higherEntry(current.getKey());
//            if (current == null) {
//                current = ring.firstEntry();
//            }
//            if (current != null && current.getKey().equals(entry.getKey())) {
//                break;
//            }
//        }
//
//        replicas.addAll(seen);
//        return replicas;
//    }
//
//    public synchronized int  getPhysicalNodeCount() {
//        return (int) ring.values().stream().distinct().count();
//    }
//}

package com.g23.CPEN431.A12;


import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Consistent Hash Ring using MurmurHash3 for distributed key-value store
 * AI was used in implementation
 */
public class ConsistentHashRing {

    // Ring: hash position -> node ID (e.g., "localhost:5000")
    private final TreeMap<Integer, String> ring;

    // MurmurHash3 32-bit function (fast, good distribution)
    private final HashFunction hashFunction;

    private String myAddress;

    private static final int VNODES_PER_NODE = 32;

    public ConsistentHashRing(String myAddress) {
        this.ring = new TreeMap<>();
        this.hashFunction = Hashing.murmur3_32_fixed();
        this.myAddress = myAddress;
    }

    public void addNode(String physicalNode) {
        for (int i = 0; i < VNODES_PER_NODE; i++) {
            String vnodeName = physicalNode + "#vnode" + i;
            int vnodeHash = Hashing.murmur3_32_fixed()
                    .hashString(vnodeName, StandardCharsets.UTF_8)
                    .asInt();
            ring.put(vnodeHash, physicalNode);
        }
    }

    public synchronized List<int[]> addNodeAndGetMigrationRanges(String physicalNode) {
        List<int[]> ranges = new ArrayList<>();

        for (int i = 0; i < VNODES_PER_NODE; i++) {
            String vnodeName = physicalNode + "#vnode" + i;
            int vnodeHash = Hashing.murmur3_32_fixed()
                    .hashString(vnodeName, StandardCharsets.UTF_8)
                    .asInt();

            // Before inserting: am I the current successor for this position?
            Map.Entry<Integer, String> successor = ring.ceilingEntry(vnodeHash);
            if (successor == null) successor = ring.firstEntry();

            if (successor != null && successor.getValue().equals(myAddress)) {
                Map.Entry<Integer, String> pred = ring.lowerEntry(vnodeHash);
                int predHash = (pred == null) ? ring.lastKey() : pred.getKey();
                ranges.add(new int[]{predHash + 1, vnodeHash});
            }

            ring.put(vnodeHash, physicalNode);
        }

        return ranges;
    }

    public synchronized void removeNode(String node) {
        for (int i = 0; i < VNODES_PER_NODE; i++) {
            String vnodeName = node + "#vnode" + i;
            int vnodeHash = Hashing.murmur3_32_fixed()
                    .hashString(vnodeName, StandardCharsets.UTF_8)
                    .asInt();
            ring.remove(vnodeHash);
        }
    }

    /**
     * Find which node is responsible for a given key (String version)
     */
    public synchronized String getResponsibleNode(String key) {
        if (ring.isEmpty()) return null;
        int keyHash = hashFunction.hashString(key, StandardCharsets.UTF_8).asInt();
        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
        if (entry == null) entry = ring.firstEntry();
        String responsibleNode = entry.getValue();
        System.out.println("[HashRing] Key '" + key + "' (hash=" + keyHash
                + ") -> Node " + responsibleNode + " (pos=" + entry.getKey() + ")");
        return responsibleNode;
    }

    /**
     * Get responsible node using ByteString key (for protobuf integration)
     */
    public synchronized String getResponsibleNode(com.google.protobuf.ByteString key) {
        return getResponsibleNode(key.toStringUtf8());
    }

    private int hash(String input) {
        return hashFunction.hashString(input, StandardCharsets.UTF_8).asInt();
    }

    public synchronized int size() {
        return ring.size();
    }

    public synchronized boolean containsNode(String nodeId) {
        return ring.containsValue(nodeId);
    }

    public synchronized void printRing() {
        System.out.println("\n===== Hash Ring State =====");
        System.out.println("Hash function: MurmurHash3 32-bit");
        System.out.println("Total nodes: " + ring.size());
        System.out.println("Hash space: -2147483648 to 2147483647");
        for (Map.Entry<Integer, String> entry : ring.entrySet()) {
            System.out.printf("  Position %11d (0x%08X) -> %s%n",
                    entry.getKey(), entry.getKey(), entry.getValue());
        }
        System.out.println("===========================\n");
    }

    /**
     * Get responsible node for a key (byte array), skipping pending nodes.
     * Pending nodes are mid-migration after rejoin and not ready to serve requests.
     */
    public synchronized String getNode(byte[] key, Set<String> pendingNodes) {
        if (ring.isEmpty()) return null;

        int keyHash = hashFunction.hashBytes(key).asInt();
        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
        if (entry == null) entry = ring.firstEntry();

        // Walk forward past any pending nodes
        Map.Entry<Integer, String> start = entry;
        int steps = 0;
        while (entry != null && pendingNodes.contains(entry.getValue())
                && steps < ring.size()) {
            entry = ring.higherEntry(entry.getKey());
            if (entry == null) entry = ring.firstEntry();
            if (entry != null && entry.getKey().equals(start.getKey())) break;
            steps++;
        }

        return entry != null ? entry.getValue() : start.getValue();
    }

    /**
     * Overload with no pending nodes — used by internal callers that don't
     * need pending-node awareness (e.g. migration range computation,
     * re-replication logic).
     */
    public synchronized String getNode(byte[] key) {
        return getNode(key, Collections.emptySet());
    }

    /**
     * Get replica nodes for a key, skipping pending nodes.
     */
    public synchronized List<String> getReplicaNodes(byte[] key, int replicationFactor,
                                                     Set<String> pendingNodes) {
        List<String> replicas = new ArrayList<>();
        if (ring.isEmpty() || replicationFactor <= 0) return replicas;

        int keyHash = hashFunction.hashBytes(key).asInt();
        Map.Entry<Integer, String> entry = ring.ceilingEntry(keyHash);
        if (entry == null) entry = ring.firstEntry();

        Set<String> seen = new LinkedHashSet<>();
        Map.Entry<Integer, String> current = entry;
        int steps = 0;

        while (current != null && seen.size() < replicationFactor
                && steps < ring.size()) {
            String addr = current.getValue();
            if (!seen.contains(addr) && !pendingNodes.contains(addr)) {
                seen.add(addr);
            }
            current = ring.higherEntry(current.getKey());
            if (current == null) current = ring.firstEntry();
            if (current != null && current.getKey().equals(entry.getKey())) break;
            steps++;
        }

        replicas.addAll(seen);
        return replicas;
    }

    /**
     * Overload with no pending nodes — used by internal callers
     * (re-replication, migration range computation, refreshReplicasForNode).
     */
    public synchronized List<String> getReplicaNodes(byte[] key, int replicationFactor) {
        return getReplicaNodes(key, replicationFactor, Collections.emptySet());
    }

    /**
     * Total physical node count (all nodes including pending).
     * Used for Ring status logging only.
     */
    public synchronized int getPhysicalNodeCount() {
        return (int) ring.values().stream().distinct().count();
    }
    /** Compute migration ranges WITHOUT adding node to ring yet */
    public synchronized List<int[]> getMigrationRanges(String physicalNode) {
        List<int[]> ranges = new ArrayList<>();
        for (int i = 0; i < VNODES_PER_NODE; i++) {
            String vnodeName = physicalNode + "#vnode" + i;
            int vnodeHash = Hashing.murmur3_32_fixed()
                    .hashString(vnodeName, StandardCharsets.UTF_8).asInt();
            Map.Entry<Integer, String> successor = ring.ceilingEntry(vnodeHash);
            if (successor == null) successor = ring.firstEntry();
            if (successor != null && successor.getValue().equals(myAddress)) {
                Map.Entry<Integer, String> pred = ring.lowerEntry(vnodeHash);
                int predHash = (pred == null) ? ring.lastKey() : pred.getKey();
                ranges.add(new int[]{predHash + 1, vnodeHash});
            }
            // NOTE: do NOT add to ring here
        }
        return ranges;
    }
}
