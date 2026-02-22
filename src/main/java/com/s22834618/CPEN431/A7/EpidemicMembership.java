package com.s22834618.CPEN431.A7;

import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;

/**
 * Epidemic/Gossip-based membership protocol with push-pull anti-entropy
 * - Uses fixed bidirectional ring topology for heartbeats
 * - Detects failures when nodes stop responding
 * - Gossips failure information using push-pull protocol
 * - Updates hash ring when failures detected
 * - Runs on separate UDP socket (udpPort + 1000)
 */
public class EpidemicMembership {
    //gossip protocol T * log(N+M)

    // Timing constants
    private static final long HEARTBEAT_INTERVAL_MS = 1000;   // Keep at 1s
    private static final long FAILURE_TIMEOUT_MS = 40000;     // Change from 10000 to 20000
    private static final long GOSSIP_INTERVAL_MS = 1000;      // Change from 500 to 1000
    private static final long GOSSIP_TTL_MS = 40000;
    private static final long STARTUP_GRACE_PERIOD_MS = 60000;// Stop gossiping after 10 seconds

    // Topology constants
    private static final int NEIGHBORS_EACH_SIDE = 3;  // Monitor 3 before, 3 after in ring
    private static final int GOSSIP_FANOUT = 4;         // Gossip to 3 random peers

    // Membership state
    private final ConcurrentHashMap<String, Long> lastHeartbeat;  // node -> last heard timestamp
    private final ConcurrentHashMap<String, Boolean> nodeStatus;  // node -> alive/dead
    private final ConcurrentHashMap<String, FailureInfo> failureHistory;
    private final List<String> allNodes;
    private final List<String> myNeighbors;  // Fixed subset to heartbeat
    private final String myAddress;
    private final ConsistentHashRing hashRing;

    // Network
    private final DatagramSocket epidemicSocket;
    private final int epidemicPort;
    private volatile boolean running = false;

    // Threads
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(3);

    // Message types
    private static final byte MSG_HEARTBEAT = 0x01;
    private static final byte MSG_GOSSIP_PUSH = 0x02;
    private static final byte MSG_GOSSIP_PULL = 0x03;

    /**
     * Failure information with timestamp
     */
    private static class FailureInfo {
        long detectedAt;

        FailureInfo(long detectedAt) {
            this.detectedAt = detectedAt;
        }
    }

    public EpidemicMembership(String myAddress, List<String> allNodes,
                              ConsistentHashRing hashRing, int udpPort) throws IOException {
        this.myAddress = myAddress;
        this.allNodes = new ArrayList<>(allNodes);
        this.hashRing = hashRing;

        this.lastHeartbeat = new ConcurrentHashMap<>();
        this.nodeStatus = new ConcurrentHashMap<>();
        this.failureHistory = new ConcurrentHashMap<>();
        this.myNeighbors = new ArrayList<>();

        // Create dedicated socket for epidemic protocol (port = udpPort + 1000)
        this.epidemicPort = udpPort + 1000;
        this.epidemicSocket = new DatagramSocket(epidemicPort);

        // Initialize all nodes as alive
        long now = System.currentTimeMillis();
        for (String node : allNodes) {
            if (!node.equals(myAddress)) {
                lastHeartbeat.put(node, now);
                nodeStatus.put(node, true);
            }
        }

        // Assign fixed neighbors in bidirectional ring
        assignNeighbors();

//        System.out.println("[Epidemic] Initialized on port " + epidemicPort);
//        System.out.println("[Epidemic] Total nodes: " + allNodes.size());
//        System.out.println("[Epidemic] My neighbors: " + myNeighbors);
    }

    /**
     * Assign fixed neighbors in bidirectional ring topology
     */
    private void assignNeighbors() {
        int myIndex = allNodes.indexOf(myAddress);
        if (myIndex == -1) return;

        // Monitor NEIGHBORS_EACH_SIDE nodes in each direction
        for (int i = 1; i <= NEIGHBORS_EACH_SIDE; i++) {
            // Next neighbors (clockwise)
            int nextIdx = (myIndex + i) % allNodes.size();
            String next = allNodes.get(nextIdx);
            if (!next.equals(myAddress)) {
                myNeighbors.add(next);
            }

            // Previous neighbors (counter-clockwise)
            int prevIdx = (myIndex - i + allNodes.size()) % allNodes.size();
            String prev = allNodes.get(prevIdx);
            if (!prev.equals(myAddress)) {
                myNeighbors.add(prev);
            }
        }
    }

    /**
     * Start the epidemic protocol
     */
    public void start() {
        running = true;

        // Listener thread for incoming heartbeats/gossip on epidemic socket
        Thread.ofVirtual().name("Epidemic-Listener").start(() -> {
            byte[] buffer = new byte[2048];
            while (running) {
                try {
                    DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                    epidemicSocket.receive(packet);

                    byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
                    processEpidemicMessage(data, packet.getAddress(), packet.getPort());
                } catch (SocketException e) {
                    if (running) {
                        System.err.println("[Epidemic] Socket error: " + e.getMessage());
                    }
                } catch (Exception e) {
                    if (running) {
                        System.err.println("[Epidemic] Receive error: " + e.getMessage());
                    }
                }
            }
        });

        // Thread 1: Send heartbeats to fixed neighbors
        scheduler.scheduleAtFixedRate(
                this::sendHeartbeats,
                0,
                HEARTBEAT_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );

        // Thread 2: Detect failures AFTER grace period
        scheduler.scheduleAtFixedRate(
                this::detectFailures,
                STARTUP_GRACE_PERIOD_MS,  // ← Wait 10 seconds before first check
                3000,
                TimeUnit.MILLISECONDS
        );

        // Thread 3: Gossip failures AFTER grace period
        scheduler.scheduleAtFixedRate(
                this::gossipFailures,
                10000,  // ← Wait 10 seconds before first gossip
                GOSSIP_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );


    }

    /**
     * Stop the epidemic protocol
     */
    public void stop() {
        running = false;
        scheduler.shutdownNow();
        epidemicSocket.close();
    }

    /**
     * Send heartbeat to fixed neighbors
     */
    private void sendHeartbeats() {
        if (!running) return;

        try {
            byte[] message = buildHeartbeatMessage();

            for (String neighbor : myNeighbors) {
                try {
                    String[] parts = neighbor.split(":");
                    String host = parts[0];
                    int basePort = Integer.parseInt(parts[1]);
                    int targetEpidemicPort = basePort + 1000;

                    InetAddress address = InetAddress.getByName(host);
                    DatagramPacket packet = new DatagramPacket(
                            message, message.length, address, targetEpidemicPort
                    );

                    epidemicSocket.send(packet);
                } catch (Exception e) {
                    // Continue to next neighbor
                }
            }

        } catch (Exception e) {
            // Silent - heartbeats are best-effort
        }
    }

    /**
     * Detect failures: nodes with no heartbeat for FAILURE_TIMEOUT_MS
     */
    private void detectFailures() {
        if (!running) return;

        long now = System.currentTimeMillis();

        // Only check neighbors we're actually monitoring
        for (String neighbor : myNeighbors) {
            Long lastSeen = lastHeartbeat.get(neighbor);
            if (lastSeen == null) continue;

            Boolean currentStatus = nodeStatus.get(neighbor);
            if (currentStatus == null) currentStatus = true;

            if (now - lastSeen > FAILURE_TIMEOUT_MS) {
                if (currentStatus) {
                    markAsDead(neighbor);
                }
            } else {
                if (!currentStatus) {
                    markAsAlive(neighbor);
                }
            }
        }
    }

    /**
     * Mark node as dead and update hash ring
     */
    private void markAsDead(String node) {
        nodeStatus.put(node, false);

        // Record failure timestamp
        failureHistory.put(node, new FailureInfo(System.currentTimeMillis()));

        // CRITICAL: Remove from hash ring
        hashRing.removeNode(node);

//        System.out.println("[Epidemic] ✗ Node FAILED: " + node);
//        System.out.println("[Epidemic] Hash ring updated, active nodes: " +
//                hashRing.getPhysicalNodeCount());
    }

    /**
     * Mark node as alive and update hash ring for rejoins
     */
    private void markAsAlive(String node) {
        nodeStatus.put(node, true);

        // Remove from failure history
        failureHistory.remove(node);

        // Add back to hash ring
        hashRing.addNode(node);

//        System.out.println("[Epidemic] ✓ Node RECOVERED: " + node);
    }

    /**
     * Gossip failures using push-pull anti-entropy protocol
     */
    private void gossipFailures() {
        if (!running) return;

        long now = System.currentTimeMillis();

        // Get recent failures to gossip (within TTL)
        List<String> recentFailures = new ArrayList<>();
        for (String node : failureHistory.keySet()) {
            FailureInfo info = failureHistory.get(node);
            if (info != null &&
                    (now - info.detectedAt) < GOSSIP_TTL_MS &&
                    !nodeStatus.getOrDefault(node, true)) {
                recentFailures.add(node);
            }
        }

        if (recentFailures.isEmpty()) return;  // Nothing to gossip

        // Get alive nodes
        List<String> aliveNodes = new ArrayList<>();
        for (String node : allNodes) {
            if (!node.equals(myAddress) && nodeStatus.getOrDefault(node, true)) {
                aliveNodes.add(node);
            }
        }

        if (aliveNodes.isEmpty()) return;

        // PUSH to random subset (fanout)
        Collections.shuffle(aliveNodes);
        int fanout = Math.min(GOSSIP_FANOUT, aliveNodes.size());

        byte[] pushMsg = buildGossipPushMessage(recentFailures);

        for (int i = 0; i < fanout; i++) {
            String target = aliveNodes.get(i);

            try {
                String[] parts = target.split(":");
                int targetPort = Integer.parseInt(parts[1]) + 1000;

                InetAddress address = InetAddress.getByName(parts[0]);
                DatagramPacket packet = new DatagramPacket(
                        pushMsg, pushMsg.length, address, targetPort
                );

                epidemicSocket.send(packet);

            } catch (Exception e) {
                // Continue to next peer
            }
        }
    }

    /**
     * Process incoming epidemic message
     */
    public void processEpidemicMessage(byte[] payload, InetAddress sender, int senderPort) {
        if (payload.length < 1) return;

        byte msgType = payload[0];

        if (msgType == MSG_HEARTBEAT) {
            handleHeartbeat(payload, sender, senderPort);
        } else if (msgType == MSG_GOSSIP_PUSH) {
            handleGossipPush(payload, sender, senderPort);
        } else if (msgType == MSG_GOSSIP_PULL) {
            handleGossipPull(payload);
        }
    }

    /**
     * Handle received heartbeat
     */
    private void handleHeartbeat(byte[] payload, InetAddress sender, int senderPort) {
        try {
            ByteBuffer buf = ByteBuffer.wrap(payload);
            buf.get();  // Skip message type

            byte[] senderBytes = new byte[buf.remaining()];
            buf.get(senderBytes);
            String senderAddress = new String(senderBytes);

            // Update last heartbeat time using OUR local clock
            lastHeartbeat.put(senderAddress, System.currentTimeMillis());

        } catch (Exception e) {
            // Ignore malformed messages
        }
    }

    /**
     * Handle incoming gossip push - merge failures and respond with pull
     */
    private void handleGossipPush(byte[] payload, InetAddress sender, int senderPort) {
        try {
            // Parse received failures
            List<String> receivedFailures = parseGossipMessage(payload);

            // Merge with our failures
            for (String deadNode : receivedFailures) {
                Boolean currentStatus = nodeStatus.get(deadNode);
                if (currentStatus != null && currentStatus) {
                    // We didn't know about this failure
                    markAsDead(deadNode);
                }
            }

            // PULL: Respond with our failure list
            long now = System.currentTimeMillis();
            List<String> ourFailures = new ArrayList<>();
            for (String node : failureHistory.keySet()) {
                FailureInfo info = failureHistory.get(node);
                if (info != null &&
                        (now - info.detectedAt) < GOSSIP_TTL_MS &&
                        !nodeStatus.getOrDefault(node, true)) {
                    ourFailures.add(node);
                }
            }

            byte[] pullMsg = buildGossipPullMessage(ourFailures);

            DatagramPacket packet = new DatagramPacket(
                    pullMsg, pullMsg.length, sender, senderPort
            );

            epidemicSocket.send(packet);

        } catch (Exception e) {
            // Ignore malformed messages
        }
    }

    /**
     * Handle incoming gossip pull response - merge failures
     */
    private void handleGossipPull(byte[] payload) {
        try {
            List<String> receivedFailures = parseGossipMessage(payload);

            // Merge with our failures
            for (String deadNode : receivedFailures) {
                Boolean currentStatus = nodeStatus.get(deadNode);
                if (currentStatus != null && currentStatus) {
                    markAsDead(deadNode);
                }
            }

        } catch (Exception e) {
            // Ignore malformed messages
        }
    }

    /**
     * Build heartbeat message: [MSG_TYPE][SENDER_ADDRESS]
     */
    private byte[] buildHeartbeatMessage() {
        byte[] senderBytes = myAddress.getBytes();
        ByteBuffer buf = ByteBuffer.allocate(1 + senderBytes.length);

        buf.put(MSG_HEARTBEAT);
        buf.put(senderBytes);

        return buf.array();
    }

    /**
     * Build gossip push message: [MSG_TYPE][NUM_FAILURES]([NODE_LEN][NODE])*
     */
    private byte[] buildGossipPushMessage(List<String> failures) {
        int size = 1 + 4;  // type + count
        for (String node : failures) {
            size += 4 + node.length();
        }

        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.put(MSG_GOSSIP_PUSH);
        buf.putInt(failures.size());

        for (String node : failures) {
            byte[] nodeBytes = node.getBytes();
            buf.putInt(nodeBytes.length);
            buf.put(nodeBytes);
        }

        return buf.array();
    }

    /**
     * Build gossip pull message (response): [MSG_TYPE][NUM_FAILURES]([NODE_LEN][NODE])*
     */
    private byte[] buildGossipPullMessage(List<String> failures) {
        int size = 1 + 4;
        for (String node : failures) {
            size += 4 + node.length();
        }

        ByteBuffer buf = ByteBuffer.allocate(size);
        buf.put(MSG_GOSSIP_PULL);
        buf.putInt(failures.size());

        for (String node : failures) {
            byte[] nodeBytes = node.getBytes();
            buf.putInt(nodeBytes.length);
            buf.put(nodeBytes);
        }

        return buf.array();
    }

    /**
     * Parse gossip message (push or pull)
     */
    private List<String> parseGossipMessage(byte[] payload) {
        List<String> failures = new ArrayList<>();

        try {
            ByteBuffer buf = ByteBuffer.wrap(payload);
            buf.get();  // Skip message type

            int numFailures = buf.getInt();

            for (int i = 0; i < numFailures; i++) {
                int nodeLen = buf.getInt();
                byte[] nodeBytes = new byte[nodeLen];
                buf.get(nodeBytes);
                failures.add(new String(nodeBytes));
            }
        } catch (Exception e) {
            // Return empty on error
        }

        return failures;
    }

    /**
     * Check if a node is currently alive
     */
    public boolean isAlive(String nodeAddress) {
        return nodeStatus.getOrDefault(nodeAddress, true);
    }

    /**
     * Get list of all alive nodes
     */
    public List<String> getAliveNodes() {
        List<String> alive = new ArrayList<>();
        for (String node : allNodes) {
            if (nodeStatus.getOrDefault(node, true)) {
                alive.add(node);
            }
        }
        return alive;
    }
}