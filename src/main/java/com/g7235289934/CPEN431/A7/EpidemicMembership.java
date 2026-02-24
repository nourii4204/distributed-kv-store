////package com.s22834618.CPEN431.A7;
////
////import java.io.IOException;
////import java.net.*;
////import java.nio.ByteBuffer;
////import java.util.*;
////import java.util.concurrent.*;
////
/////**
//// * SWIM Protocol with Refutation and Recovery Gossip
//// *
//// * New features:
//// * - Refutation: If I hear I'm suspected, I refute by broadcasting ALIVE with higher incarnation
//// * - Recovery gossip: Transitions to ALIVE are gossiped (not just SUSPECT/DEAD)
//// */
////public class EpidemicMembership {
////
////    // === Timing Parameters ===
////    private static final long PROTOCOL_INTERVAL_MS = 1000;
////    private static final int SUSPECT_TIMEOUT_ROUNDS = 10;
////    private static final long SUSPECT_TIMEOUT_MS = SUSPECT_TIMEOUT_ROUNDS * PROTOCOL_INTERVAL_MS;
////    private static final int FAILURE_TIMEOUT_ROUNDS = 20;
////    private static final long FAILURE_TIMEOUT_MS = FAILURE_TIMEOUT_ROUNDS * PROTOCOL_INTERVAL_MS;
////    private static final long STARTUP_GRACE_PERIOD_MS = 25000;
////    private static final long GOSSIP_TTL_MS = 60000;
////
////    // === Topology Parameters ===
////    private static final int STEADY_STATE_FANOUT = 2;
////    private static final int SUSPECT_FANOUT = 3;
////    private static final int DEAD_FANOUT = 3;
////    private static final int ALIVE_FANOUT = 3;  // NEW: Gossip recoveries
////    private static final int REFUTE_FANOUT = 5;  // NEW: Broadcast refutations widely
////    private static final int INDIRECT_PING_COUNT = 3;
////
////    // === Message Types ===
////    private static final byte MSG_PING = 0x01;
////    private static final byte MSG_PING_REQ = 0x02;
////    private static final byte MSG_ACK = 0x03;
////
////    // === Node States ===
////    private enum NodeState {
////        ALIVE,
////        SUSPECT,
////        DEAD
////    }
////
////    // === Optimized Member Information ===
////    private static class MemberInfo {
////        int stateAndIncarnation;
////        long lastHeartbeat;
////        long stateChangeTime;
////
////        MemberInfo(NodeState state, long lastHeartbeat, int incarnation) {
////            this.stateAndIncarnation = (incarnation << 2) | state.ordinal();
////            this.lastHeartbeat = lastHeartbeat;
////            this.stateChangeTime = System.currentTimeMillis();
////        }
////
////        NodeState getState() {
////            return NodeState.values()[stateAndIncarnation & 0x3];
////        }
////
////        void setState(NodeState state) {
////            stateAndIncarnation = (stateAndIncarnation & ~0x3) | state.ordinal();
////            stateChangeTime = System.currentTimeMillis();
////        }
////
////        int getIncarnation() {
////            return stateAndIncarnation >>> 2;
////        }
////
////        void setIncarnation(int inc) {
////            stateAndIncarnation = (inc << 2) | (stateAndIncarnation & 0x3);
////        }
////
////        void incrementIncarnation() {
////            stateAndIncarnation += 4;
////        }
////    }
////
////    // === Gossip Entry ===
////    private static class GossipEntry {
////        String nodeAddress;
////        NodeState state;
////        int incarnation;
////
////        GossipEntry(String addr, NodeState state, int inc) {
////            this.nodeAddress = addr;
////            this.state = state;
////            this.incarnation = inc;
////        }
////    }
////
////    // === State ===
////    private final ConcurrentHashMap<String, MemberInfo> members;
////    private final String myAddress;
////    private final ConsistentHashRing hashRing;
////    private final long startupTime;
////    private int myIncarnation;
////
////    // === Network ===
////    private final DatagramSocket epidemicSocket;
////    private final int epidemicPort;
////    private volatile boolean running = false;
////
////    // === Threading ===
////    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
////
////    public EpidemicMembership(String myAddress, List<String> allNodes,
////                              ConsistentHashRing hashRing, int udpPort) throws IOException {
////        this.myAddress = myAddress;
////        this.hashRing = hashRing;
////        this.startupTime = System.currentTimeMillis();
////        this.myIncarnation = 0;
////
////        this.members = new ConcurrentHashMap<>();
////
////        long now = System.currentTimeMillis();
////        for (String node : allNodes) {
////            if (!node.equals(myAddress)) {
////                members.put(node, new MemberInfo(NodeState.ALIVE, now, 0));
////            }
////        }
////
////        this.epidemicPort = udpPort + 1000;
////        this.epidemicSocket = new DatagramSocket(epidemicPort);
////
//////        System.err.println("[SWIM] Initialized on port " + epidemicPort +
//////                " with " + allNodes.size() + " nodes");
////    }
////
////    public void start() {
////        running = true;
////        Thread.ofVirtual().name("Gossip-Listener").start(this::listenLoop);
////        scheduler.scheduleAtFixedRate(
////                this::protocolRound,
////                STARTUP_GRACE_PERIOD_MS,
////                PROTOCOL_INTERVAL_MS,
////                TimeUnit.MILLISECONDS
////        );
////    }
////
////    public void stop() {
////        running = false;
////        scheduler.shutdownNow();
////        epidemicSocket.close();
////    }
////
////    private void protocolRound() {
////        if (!running) return;
////
////        try {
////            long now = System.currentTimeMillis();
////
////            String target = pickRandomPingTarget();
////            if (target != null) {
////                pingNode(target);
////            }
////
////            updateMemberStates(now);
////            gossipStateChanges(now);
////
////        } catch (Exception e) {
////            System.err.println("[SWIM] Protocol round error: " + e.getMessage());
////        }
////    }
////
////    private String pickRandomPingTarget() {
////        List<String> candidates = new ArrayList<>();
////
////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
////            if (!e.getKey().equals(myAddress) &&
////                    e.getValue().getState() != NodeState.DEAD) {
////                candidates.add(e.getKey());
////            }
////        }
////
////        if (candidates.isEmpty()) return null;
////
////        Collections.shuffle(candidates);
////        return candidates.get(0);
////    }
////
////    private void pingNode(String target) {
////        try {
////            byte[] pingMsg = buildPingMessage();
////            sendTo(target, pingMsg);
////        } catch (Exception e) {
////            // Ping failed
////        }
////    }
////
////    private void updateMemberStates(long now) {
////        for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
////            String node = entry.getKey();
////            MemberInfo info = entry.getValue();
////
////            switch (info.getState()) {
////                case ALIVE:
////                    if (now - info.lastHeartbeat > FAILURE_TIMEOUT_MS) {
////                        transitionToSuspect(node, info);
////                    }
////                    break;
////
////                case SUSPECT:
////                    if (now - info.stateChangeTime > SUSPECT_TIMEOUT_MS) {
////                        transitionToDead(node, info);
////                    }
////                    break;
////
////                case DEAD:
////                    break;
////            }
////        }
////    }
////
////    private void transitionToSuspect(String node, MemberInfo info) {
//////        System.err.println("[SWIM] Node SUSPECTED: " + node +
//////                " (incarnation " + info.getIncarnation() + " → " +
//////                (info.getIncarnation() + 1) + ")");
////
////        info.setState(NodeState.SUSPECT);
////        info.incrementIncarnation();
////
////        indirectPing(node);
////    }
////
////    private void transitionToDead(String node, MemberInfo info) {
//////        System.err.println("[SWIM] Node CONFIRMED DEAD: " + node +
//////                " (incarnation " + info.getIncarnation() + " → " +
//////                (info.getIncarnation() + 1) + ")");
////
////        info.setState(NodeState.DEAD);
////        info.incrementIncarnation();
////
////        hashRing.removeNode(node);
////
//////        System.err.println("[SWIM] Hash ring updated, active nodes: " +
//////                hashRing.getPhysicalNodeCount());
////    }
////
////    private void transitionToAlive(String node, MemberInfo info) {
////        NodeState oldState = info.getState();
////
//////        System.err.println("[SWIM] Node RECOVERED: " + node +
//////                " (was " + oldState + ", incarnation " +
//////                info.getIncarnation() + " → " +
//////                (info.getIncarnation() + 1) + ")");
////
////        info.setState(NodeState.ALIVE);
////        info.lastHeartbeat = System.currentTimeMillis();
////        info.incrementIncarnation();
////
////        if (oldState == NodeState.DEAD) {
////            hashRing.addNode(node);
////        }
////    }
////
////    private void indirectPing(String suspectedNode) {
////        List<String> witnesses = pickRandomWitnesses(INDIRECT_PING_COUNT, suspectedNode);
////
////        byte[] pingReqMsg = buildPingReqMessage(suspectedNode);
////
////        for (String witness : witnesses) {
////            sendTo(witness, pingReqMsg);
////        }
////    }
////
////    private List<String> pickRandomWitnesses(int count, String exclude) {
////        List<String> candidates = new ArrayList<>();
////
////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
////            if (!e.getKey().equals(myAddress) &&
////                    !e.getKey().equals(exclude) &&
////                    e.getValue().getState() == NodeState.ALIVE) {
////                candidates.add(e.getKey());
////            }
////        }
////
////        Collections.shuffle(candidates);
////        return candidates.subList(0, Math.min(count, candidates.size()));
////    }
////
////    /**
////     * Gossip about recent state changes
////     * NOW INCLUDES: SUSPECT, DEAD, and ALIVE (recoveries)
////     */
////    private void gossipStateChanges(long now) {
////        List<GossipEntry> toGossip = new ArrayList<>();
////
////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
////            MemberInfo info = e.getValue();
////
////            // Gossip about recent state changes (within TTL)
////            if (now - info.stateChangeTime < GOSSIP_TTL_MS) {
////                NodeState state = info.getState();
////
////                // NEW: Also gossip ALIVE if it's a recovery
////                if (state == NodeState.SUSPECT ||
////                        state == NodeState.DEAD ||
////                        state == NodeState.ALIVE) {
////
////                    toGossip.add(new GossipEntry(
////                            e.getKey(),
////                            state,
////                            info.getIncarnation()
////                    ));
////                }
////            }
////        }
////
////        if (toGossip.isEmpty()) {
////            return;
////        }
////
////        int fanout = calculateGossipFanout(toGossip);
////
////        byte[] gossipMsg = buildGossipMessage(toGossip);
////        List<String> targets = pickRandomGossipTargets(fanout);
////
////        for (String target : targets) {
////            sendTo(target, gossipMsg);
////        }
////    }
////
////    /**
////     * Calculate fanout based on state changes
////     * NEW: ALIVE transitions also get higher fanout
////     */
////    private int calculateGossipFanout(List<GossipEntry> entries) {
////        for (GossipEntry entry : entries) {
////            if (entry.state == NodeState.DEAD) {
////                return DEAD_FANOUT;
////            }
////        }
////
////        for (GossipEntry entry : entries) {
////            if (entry.state == NodeState.SUSPECT) {
////                return SUSPECT_FANOUT;
////            }
////        }
////
////        for (GossipEntry entry : entries) {
////            if (entry.state == NodeState.ALIVE) {
////                return ALIVE_FANOUT;  // NEW: Gossip recoveries
////            }
////        }
////
////        return STEADY_STATE_FANOUT;
////    }
////
////    private List<String> pickRandomGossipTargets(int count) {
////        List<String> candidates = new ArrayList<>();
////
////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
////            if (!e.getKey().equals(myAddress) &&
////                    e.getValue().getState() != NodeState.DEAD) {
////                candidates.add(e.getKey());
////            }
////        }
////
////        Collections.shuffle(candidates);
////        return candidates.subList(0, Math.min(count, candidates.size()));
////    }
////
////    private byte[] buildPingMessage() {
////        ByteBuffer buf = ByteBuffer.allocate(4096);
////
////        buf.put(MSG_PING);
////        writeString(buf, myAddress);
////        buf.putInt(myIncarnation);
////
////        long now = System.currentTimeMillis();
////        List<GossipEntry> gossip = new ArrayList<>();
////
////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
////            MemberInfo info = e.getValue();
////
////            if (now - info.stateChangeTime < GOSSIP_TTL_MS) {
////                NodeState state = info.getState();
////                // Include SUSPECT, DEAD, and ALIVE
////                if (state == NodeState.SUSPECT ||
////                        state == NodeState.DEAD ||
////                        state == NodeState.ALIVE) {
////
////                    gossip.add(new GossipEntry(
////                            e.getKey(),
////                            state,
////                            info.getIncarnation()
////                    ));
////                }
////            }
////        }
////
////        writeGossipEntries(buf, gossip);
////
////        return Arrays.copyOf(buf.array(), buf.position());
////    }
////
////    private byte[] buildGossipMessage(List<GossipEntry> entries) {
////        ByteBuffer buf = ByteBuffer.allocate(4096);
////
////        buf.put(MSG_PING);
////        writeString(buf, myAddress);
////        buf.putInt(myIncarnation);
////
////        writeGossipEntries(buf, entries);
////
////        return Arrays.copyOf(buf.array(), buf.position());
////    }
////
////    private void writeGossipEntries(ByteBuffer buf, List<GossipEntry> entries) {
////        buf.putInt(entries.size());
////
////        for (GossipEntry entry : entries) {
////            writeString(buf, entry.nodeAddress);
////            buf.put((byte) entry.state.ordinal());
////            buf.putInt(entry.incarnation);
////        }
////    }
////
////    private byte[] buildPingReqMessage(String suspectNode) {
////        ByteBuffer buf = ByteBuffer.allocate(256);
////
////        buf.put(MSG_PING_REQ);
////        writeString(buf, myAddress);
////        writeString(buf, suspectNode);
////
////        return Arrays.copyOf(buf.array(), buf.position());
////    }
////
////    private byte[] buildAckMessage() {
////        ByteBuffer buf = ByteBuffer.allocate(256);
////
////        buf.put(MSG_ACK);
////        writeString(buf, myAddress);
////
////        return Arrays.copyOf(buf.array(), buf.position());
////    }
////
////    private void listenLoop() {
////        byte[] buffer = new byte[4096];
////
////        while (running) {
////            try {
////                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
////                epidemicSocket.receive(packet);
////
////                byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
////                handleMessage(data, packet.getAddress(), packet.getPort());
////
////            } catch (SocketException e) {
////                if (running) {
////                    System.err.println("[SWIM] Socket error: " + e.getMessage());
////                }
////            } catch (Exception e) {
////                if (running) {
////                    System.err.println("[SWIM] Receive error: " + e.getMessage());
////                }
////            }
////        }
////    }
////
////    private void handleMessage(byte[] data, InetAddress sender, int port) {
////        if (data.length < 1) return;
////
////        byte msgType = data[0];
////
////        switch (msgType) {
////            case MSG_PING:
////                handlePing(data, sender, port);
////                break;
////            case MSG_PING_REQ:
////                handlePingReq(data);
////                break;
////            case MSG_ACK:
////                handleAck(data);
////                break;
////        }
////    }
////
////    private void handlePing(byte[] data, InetAddress sender, int port) {
////        try {
////            ByteBuffer buf = ByteBuffer.wrap(data);
////            buf.get();
////
////            String senderAddr = readString(buf);
////            int senderIncarnation = buf.getInt();
////
////            long now = System.currentTimeMillis();
////            MemberInfo info = members.get(senderAddr);
////
////            if (info != null) {
////                if (info.getState() != NodeState.ALIVE) {
////                    transitionToAlive(senderAddr, info);
////                } else {
////                    info.lastHeartbeat = now;
////                }
////            } else {
////                members.put(senderAddr, new MemberInfo(NodeState.ALIVE, now, senderIncarnation));
////            }
////
////            // Merge gossip entries
////            int numEntries = buf.getInt();
////            for (int i = 0; i < numEntries; i++) {
////                String node = readString(buf);
////                NodeState state = NodeState.values()[buf.get()];
////                int incarnation = buf.getInt();
////
////                mergeStateChange(node, state, incarnation);
////            }
////
////            byte[] ack = buildAckMessage();
////            sendTo(sender, port, ack);
////
////        } catch (Exception e) {
////            // Ignore malformed
////        }
////    }
////
////    private void handleAck(byte[] data) {
////        try {
////            ByteBuffer buf = ByteBuffer.wrap(data);
////            buf.get();
////
////            String senderAddr = readString(buf);
////
////            MemberInfo info = members.get(senderAddr);
////            if (info != null) {
////                if (info.getState() != NodeState.ALIVE) {
////                    transitionToAlive(senderAddr, info);
////                } else {
////                    info.lastHeartbeat = System.currentTimeMillis();
////                }
////            }
////
////        } catch (Exception e) {
////            // Ignore
////        }
////    }
////
////    private void handlePingReq(byte[] data) {
////        try {
////            ByteBuffer buf = ByteBuffer.wrap(data);
////            buf.get();
////
////            String requester = readString(buf);
////            String suspect = readString(buf);
////
////            pingNode(suspect);
////
////        } catch (Exception e) {
////            // Ignore
////        }
////    }
////
////    /**
////     * Merge incoming state change
////     * NEW: REFUTATION - If I hear I'm suspected/dead, I refute!
////     */
////    private void mergeStateChange(String node, NodeState newState, int newIncarnation) {
////        // NEW: REFUTATION - If someone says I'm suspect/dead, refute!
////        if (node.equals(myAddress)) {
////            if (newState == NodeState.SUSPECT || newState == NodeState.DEAD) {
////                refuteAccusation(newIncarnation);
////            }
////            return;
////        }
////
////        MemberInfo info = members.get(node);
////        if (info == null) {
////            info = new MemberInfo(newState, System.currentTimeMillis(), newIncarnation);
////            members.put(node, info);
////
////            if (newState == NodeState.DEAD) {
////                hashRing.removeNode(node);
////            }
////            return;
////        }
////
////        int currentIncarnation = info.getIncarnation();
////
////        if (newIncarnation > currentIncarnation) {
////            NodeState oldState = info.getState();
////
////            switch (newState) {
////                case ALIVE:
////                    if (oldState != NodeState.ALIVE) {
////                        transitionToAlive(node, info);
////                    }
////                    info.setIncarnation(newIncarnation);
////                    break;
////
////                case SUSPECT:
////                    if (oldState == NodeState.ALIVE) {
////                        info.setState(NodeState.SUSPECT);
////                        info.setIncarnation(newIncarnation);
////                    }
////                    break;
////
////                case DEAD:
////                    if (oldState != NodeState.DEAD) {
////                        info.setState(NodeState.DEAD);
////                        info.setIncarnation(newIncarnation);
////                        hashRing.removeNode(node);
////                    }
////                    break;
////            }
////        } else if (newIncarnation == currentIncarnation) {
////            if (newState == NodeState.ALIVE) {
////                info.lastHeartbeat = System.currentTimeMillis();
////            }
////        }
////        //ignore if new incarnation  is smaller than current (logical clock)
////    }
////
////    /**
////     * NEW: Refutation
////     * If I hear I'm suspected or dead, broadcast ALIVE with higher incarnation
////     */
////    private void refuteAccusation(int accusedIncarnation) {
//////        System.err.println("[SWIM] REFUTATION! Someone suspects me with incarnation " +
//////                accusedIncarnation + ", broadcasting ALIVE with " +
//////                (accusedIncarnation + 1));
////
////        // Increment MY incarnation to be higher than the accusation
////        myIncarnation = Math.max(myIncarnation, accusedIncarnation) + 1;
////
////        // Build refutation message (I'm ALIVE with new incarnation)
////        List<GossipEntry> refutation = new ArrayList<>();
////        refutation.add(new GossipEntry(myAddress, NodeState.ALIVE, myIncarnation));
////
////        byte[] refuteMsg = buildGossipMessage(refutation);
////
////        // Broadcast to many nodes (higher fanout for refutations)
////        List<String> targets = pickRandomGossipTargets(REFUTE_FANOUT);
////
////        for (String target : targets) {
////            sendTo(target, refuteMsg);
////        }
////    }
////
////    // === Utility Methods ===
////
////    private void sendTo(String target, byte[] data) {
////        try {
////            String[] parts = target.split(":");
////            int targetPort = Integer.parseInt(parts[1]) + 1000;
////            InetAddress addr = InetAddress.getByName(parts[0]);
////
////            DatagramPacket packet = new DatagramPacket(data, data.length, addr, targetPort);
////            epidemicSocket.send(packet);
////        } catch (Exception e) {
////            // Best effort
////        }
////    }
////
////    private void sendTo(InetAddress addr, int port, byte[] data) {
////        try {
////            DatagramPacket packet = new DatagramPacket(data, data.length, addr, port);
////            epidemicSocket.send(packet);
////        } catch (Exception e) {
////            // Best effort
////        }
////    }
////
////    private void writeString(ByteBuffer buf, String str) {
////        byte[] bytes = str.getBytes();
////        buf.putInt(bytes.length);
////        buf.put(bytes);
////    }
////
////    private String readString(ByteBuffer buf) {
////        int len = buf.getInt();
////        byte[] bytes = new byte[len];
////        buf.get(bytes);
////        return new String(bytes);
////    }
////
//////    public boolean isAlive(String nodeAddress) {
//////        MemberInfo info = members.get(nodeAddress);
//////        return info != null && info.getState() == NodeState.ALIVE;
//////    }
//////
//////    public List<String> getAliveNodes() {
//////        List<String> alive = new ArrayList<>();
//////        alive.add(myAddress);
//////
//////        for (Map.Entry<String, MemberInfo> e : members.entrySet()) {
//////            if (e.getValue().getState() == NodeState.ALIVE) {
//////                alive.add(e.getKey());
//////            }
//////        }
//////
//////        return alive;
//////    }
////}
//
////
////package com.s22834618.CPEN431.A7;
////
////import java.io.IOException;
////import java.net.*;
////import java.nio.ByteBuffer;
////import java.util.*;
////import java.util.concurrent.*;
////
////public class EpidemicMembership {
////
////    // === Timing Parameters (Tuned for EC2 stability) ===
////    private static final long PROTOCOL_INTERVAL_MS = 1000;
////    private static final int SUSPECT_THRESHOLD = 30;   // 10s of silence
////    private static final int DEAD_THRESHOLD = 60;      // 25s total silence (must be > SUSPECT)
////    private static final long STARTUP_GRACE_PERIOD_MS = 30000;
////
////    private static final byte MSG_GOSSIP = 0x05;
////    private static final int GOSSIP_FANOUT = 4;
////
////    private enum State { ALIVE, SUSPECT, DEAD }
////
////    private static class MemberInfo {
////        State state;
////        int incarnation;
////        int roundsSinceLastHeard;
////
////        MemberInfo(State state, int incarnation) {
////            this.state = state;
////            this.incarnation = incarnation;
////            this.roundsSinceLastHeard = 0;
////        }
////    }
////
////    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
////    private final String myAddress;
////    private final ConsistentHashRing hashRing;
////    private final DatagramSocket socket;
////    private int myIncarnation = 0;
////
////    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
////    private volatile boolean running = false;
////
////    public EpidemicMembership(String myAddress, List<String> allNodes,
////                              ConsistentHashRing hashRing, int udpPort) throws IOException {
////        this.myAddress = myAddress;
////        this.hashRing = hashRing;
////        this.socket = new DatagramSocket(udpPort + 1000);
////
////        for (String node : allNodes) {
////            if (!node.equals(myAddress)) {
////                members.put(node, new MemberInfo(State.ALIVE, 0));
////            }
////        }
////    }
////
////    public void start() {
////        running = true;
////        Thread.ofVirtual().name("Gossip-Listener").start(this::listenLoop);
////        scheduler.scheduleAtFixedRate(this::protocolRound, STARTUP_GRACE_PERIOD_MS,
////                PROTOCOL_INTERVAL_MS, TimeUnit.MILLISECONDS);
////    }
////
////    public void stop() {
////        running = false;
////        scheduler.shutdownNow();
////        socket.close();
////    }
////
////    private void protocolRound() {
////        if (!running) return;
////
////        try {
////            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
////                String addr = entry.getKey();
////                MemberInfo info = entry.getValue();
////                info.roundsSinceLastHeard++;
////
////                if (info.state == State.ALIVE && info.roundsSinceLastHeard >= SUSPECT_THRESHOLD) {
////                    info.state = State.SUSPECT;
////                    // Note: We DO NOT remove from hashRing here.
////                }
////                else if (info.state == State.SUSPECT && info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
////                    info.state = State.DEAD;
////                    hashRing.removeNode(addr);
////                    System.err.println("[SWIM] Node DEAD: " + addr);
////                }
////            }
////            broadcastGossip();
////        } catch (Exception ignored) {}
////    }
////
////    private void broadcastGossip() {
////        ByteBuffer buf = ByteBuffer.allocate(4096);
////        buf.put(MSG_GOSSIP);
////        writeString(buf, myAddress);
////        buf.putInt(myIncarnation);
////
////        // Include SUSPECT and DEAD nodes in the payload
////        List<Map.Entry<String, MemberInfo>> gossipList =
////                new ArrayList<>(members.entrySet());
////
////        buf.putInt(gossipList.size());
////        for (Map.Entry<String, MemberInfo> entry : gossipList) {
////            writeString(buf, entry.getKey());
////            buf.put((byte) entry.getValue().state.ordinal());
////            buf.putInt(entry.getValue().incarnation);
////        }
////
////        byte[] payload = Arrays.copyOf(buf.array(), buf.position());
////        List<String> targets = new ArrayList<>(members.keySet());
////        Collections.shuffle(targets);
////
////        targets.stream().limit(GOSSIP_FANOUT).forEach(t -> sendTo(t, payload));
////    }
////
////    private void listenLoop() {
////        byte[] buffer = new byte[4096];
////        while (running) {
////            try {
////                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
////                socket.receive(packet);
////                handleMessage(Arrays.copyOf(packet.getData(), packet.getLength()));
////            } catch (Exception ignored) {}
////        }
////    }
////
////    private void handleMessage(byte[] data) {
////        ByteBuffer buf = ByteBuffer.wrap(data);
////        if (buf.get() != MSG_GOSSIP) return;
////
////        String senderAddr = readString(buf);
////        int senderInc = buf.getInt();
////
////        // 1. Sender is definitely ALIVE
////        updateNodeState(senderAddr, State.ALIVE, senderInc);
////
////        // 2. Process Gossip
////        int numEntries = buf.getInt();
////        for (int i = 0; i < numEntries; i++) {
////            String nodeAddr = readString(buf);
////            State remoteState = State.values()[buf.get()];
////            int remoteInc = buf.getInt();
////
////            if (nodeAddr.equals(myAddress)) {
////                // IMMEDIATE REFUTATION
////                if (remoteState != State.ALIVE && remoteInc >= myIncarnation) {
////                    myIncarnation = remoteInc + 1;
////                    System.err.println("[SWIM] Refuting: " + remoteState + " (Inc " + myIncarnation + ")");
////                    broadcastGossip(); // Alert others immediately
////                }
////                continue;
////            }
////            updateNodeState(nodeAddr, remoteState, remoteInc);
////        }
////    }
////
////    private void updateNodeState(String addr, State remoteState, int remoteInc) {
////        MemberInfo local = members.get(addr);
////        if (local == null) return;
////
////        // SWIM Rule: Higher incarnation wins.
////        // If tied: DEAD > SUSPECT > ALIVE
////        boolean override = (remoteInc > local.incarnation) ||
////                (remoteInc == local.incarnation && remoteState.ordinal() > local.state.ordinal());
////
////        if (override) {
////            if (remoteState == State.ALIVE) {
////                if (local.state == State.DEAD) hashRing.addNode(addr);
////                local.roundsSinceLastHeard = 0;
////            } else if (remoteState == State.DEAD && local.state != State.DEAD) {
////                hashRing.removeNode(addr);
////            }
////            local.state = remoteState;
////            local.incarnation = remoteInc;
////        } else if (remoteState == State.ALIVE && remoteInc == local.incarnation) {
////            // Standard heartbeat for existing state
////            local.roundsSinceLastHeard = 0;
////            if (local.state == State.SUSPECT) {
////                local.state = State.ALIVE; // Clear suspicion locally
////            }
////        }
////    }
////
////    private void sendTo(String target, byte[] data) {
////        try {
////            String[] parts = target.split(":");
////            socket.send(new DatagramPacket(data, data.length,
////                    InetAddress.getByName(parts[0]), Integer.parseInt(parts[1]) + 1000));
////        } catch (Exception ignored) {}
////    }
////
////    private void writeString(ByteBuffer buf, String s) {
////        byte[] b = s.getBytes();
////        buf.putInt(b.length);
////        buf.put(b);
////    }
////
////    private String readString(ByteBuffer buf) {
////        int len = buf.getInt();
////        byte[] b = new byte[len];
////        buf.get(b);
////        return new String(b);
////    }
////}
//
//package com.s22834618.CPEN431.A7;
//
//import java.io.IOException;
//import java.net.*;
//import java.nio.ByteBuffer;
//import java.util.*;
//import java.util.concurrent.*;
//import java.util.stream.Collectors;
//
///**
// * Optimized SWIM Protocol for EC2
// * - High Hysteresis: Nodes stay in ring during SUSPECT state.
// * - Efficient Gossip: Targets only non-dead nodes to ensure reachability.
// * - Self-Defense: Nodes immediately refute false failure reports.
// */
//public class EpidemicMembership {
//
//    // === Timing Parameters ===
//    private static final long PROTOCOL_INTERVAL_MS = 1000;
//    private static final int SUSPECT_THRESHOLD = 30;   // 30s silence = Suspect
//    private static final int DEAD_THRESHOLD = 60;      // 60s silence = Dead (Remove from ring)
//    private static final long STARTUP_GRACE_PERIOD_MS = 30000;
//
//    private static final byte MSG_GOSSIP = 0x05;
//    private static final int GOSSIP_FANOUT = 4;
//
//    private enum State { ALIVE, SUSPECT, DEAD }
//
//    private static class MemberInfo {
//        State state;
//        int incarnation;
//        int roundsSinceLastHeard;
//
//        MemberInfo(State state, int incarnation) {
//            this.state = state;
//            this.incarnation = incarnation;
//            this.roundsSinceLastHeard = 0;
//        }
//    }
//
//    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
//    private final String myAddress;
//    private final ConsistentHashRing hashRing;
//    private final DatagramSocket socket;
//    private int myIncarnation = 0;
//
//    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
//    private volatile boolean running = false;
//
//    public EpidemicMembership(String myAddress, List<String> allNodes,
//                              ConsistentHashRing hashRing, int udpPort) throws IOException {
//        this.myAddress = myAddress;
//        this.hashRing = hashRing;
//        // Gossip runs on BasePort + 1000
//        this.socket = new DatagramSocket(udpPort + 1000);
//
//        for (String node : allNodes) {
//            if (!node.equals(myAddress)) {
//                members.put(node, new MemberInfo(State.ALIVE, 0));
//            }
//        }
//        System.err.println("[DEBUG-INIT] Membership initialized for " + allNodes.size() + " nodes.");
//    }
//
//    public void start() {
//        running = true;
//        Thread.ofVirtual().name("Gossip-Listener").start(this::listenLoop);
//        scheduler.scheduleAtFixedRate(this::protocolRound, STARTUP_GRACE_PERIOD_MS,
//                PROTOCOL_INTERVAL_MS, TimeUnit.MILLISECONDS);
//        System.err.println("[DEBUG-START] Protocol started. Grace period: " + STARTUP_GRACE_PERIOD_MS + "ms");
//    }
//
//    public void stop() {
//        running = false;
//        scheduler.shutdownNow();
//        socket.close();
//    }
//
//    private void protocolRound() {
//        if (!running) return;
//
//        try {
//            int suspectCount = 0;
//            int deadCount = 0;
//
//            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
//                String addr = entry.getKey();
//                MemberInfo info = entry.getValue();
//                info.roundsSinceLastHeard++;
//
//                // Transition: ALIVE -> SUSPECT
//                if (info.state == State.ALIVE && info.roundsSinceLastHeard >= SUSPECT_THRESHOLD) {
//                    info.state = State.SUSPECT;
//                    System.err.println("[DEBUG-SWIM] Marking SUSPECT: " + addr + " (Silence: " + info.roundsSinceLastHeard + "s)");
//                }
//                // Transition: SUSPECT -> DEAD
//                else if (info.state == State.SUSPECT && info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
//                    info.state = State.DEAD;
//                     hashRing.removeNode(addr);
//                    System.err.println("[DEBUG-SWIM] Transition to DEAD: " + addr );
//                }
//
//                if (info.state == State.SUSPECT) suspectCount++;
//                if (info.state == State.DEAD) deadCount++;
//            }
//
//            // Health check log every ~10 rounds
//            if (Math.random() < 0.1) {
//                System.err.println(String.format("[STATUS] Me: %s | RingNodes: %d | Suspect: %d | Dead: %d",
//                        myAddress, hashRing.getPhysicalNodeCount(), suspectCount, deadCount));
//            }
//
//            broadcastGossip();
//        } catch (Exception e) {
//            System.err.println("[DEBUG-ERR] Protocol round exception: " + e.getMessage());
//        }
//    }
//
//    private void broadcastGossip() {
//        ByteBuffer buf = ByteBuffer.allocate(8192);
//        buf.put(MSG_GOSSIP);
//        writeString(buf, myAddress);
//        buf.putInt(myIncarnation);
//
//        // Only gossip about nodes that have changed (SUSPECT/DEAD) or recent ALIVE recoveries
//        List<Map.Entry<String, MemberInfo>> gossipList = members.entrySet().stream()
//                .filter(e -> e.getValue().state != State.ALIVE || e.getValue().roundsSinceLastHeard < 2)
//                .collect(Collectors.toList());
//
//        buf.putInt(gossipList.size());
//        for (Map.Entry<String, MemberInfo> entry : gossipList) {
//            writeString(buf, entry.getKey());
//            buf.put((byte) entry.getValue().state.ordinal());
//            buf.putInt(entry.getValue().incarnation);
//        }
//
//        byte[] payload = Arrays.copyOf(buf.array(), buf.position());
//
//        // CRITICAL FIX: Only pick targets that aren't DEAD.
//        // If we try to gossip to dead nodes, the information never propagates.
//        List<String> aliveTargets = members.entrySet().stream()
//                .filter(e -> e.getValue().state != State.DEAD)
//                .map(Map.Entry::getKey)
//                .collect(Collectors.toList());
//
//        Collections.shuffle(aliveTargets);
//
//        int sent = 0;
//        for (String target : aliveTargets) {
//            if (sent >= GOSSIP_FANOUT) break;
//            sendTo(target, payload);
//            sent++;
//        }
//    }
//
//    private void listenLoop() {
//        byte[] buffer = new byte[8192];
//        while (running) {
//            try {
//                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
//                socket.receive(packet);
//                handleMessage(Arrays.copyOf(packet.getData(), packet.getLength()));
//            } catch (Exception ignored) {}
//        }
//    }
//
//    private void handleMessage(byte[] data) {
//        ByteBuffer buf = ByteBuffer.wrap(data);
//        if (buf.get() != MSG_GOSSIP) return;
//
//        String senderAddr = readString(buf);
//        int senderInc = buf.getInt();
//
//        // 1. Mark sender as ALIVE (direct observation)
//        updateNodeState(senderAddr, State.ALIVE, senderInc);
//
//        // 2. Merge incoming gossip
//        int numEntries = buf.getInt();
//        for (int i = 0; i < numEntries; i++) {
//            String nodeAddr = readString(buf);
//            State remoteState = State.values()[buf.get()];
//            int remoteInc = buf.getInt();
//
//            if (nodeAddr.equals(myAddress)) {
//                // SELF-REFUTATION: Defend our status in the ring
//                if (remoteState != State.ALIVE && remoteInc >= myIncarnation) {
//                    myIncarnation = remoteInc + 1;
//                    System.err.println("[DEBUG-SWIM] Refuting false " + remoteState + " report. New Inc: " + myIncarnation);
//                    broadcastGossip(); // Immediate defensive broadcast
//                }
//                continue;
//            }
//            updateNodeState(nodeAddr, remoteState, remoteInc);
//        }
//    }
//
//    private void updateNodeState(String addr, State remoteState, int remoteInc) {
//        MemberInfo local = members.get(addr);
//        if (local == null) return;
//
//        // SWIM logic: higher incarnation wins; if tied, DEAD > SUSPECT > ALIVE
//        boolean shouldUpdate = (remoteInc > local.incarnation) ||
//                (remoteInc == local.incarnation && remoteState.ordinal() > local.state.ordinal());
//
//        if (shouldUpdate) {
//            if (remoteState == State.ALIVE) {
//                if (local.state == State.DEAD) {
//                    hashRing.addNode(addr);
//                    System.err.println("[DEBUG-RING] Re-adding recovered node: " + addr);
//                }
//                local.roundsSinceLastHeard = 0;
//            } else if (remoteState == State.DEAD && local.state != State.DEAD) {
//                hashRing.removeNode(addr);
//                System.err.println("[DEBUG-RING] Applying remote DEAD report: " + addr);
//            }
//            local.state = remoteState;
//            local.incarnation = remoteInc;
//        } else if (remoteState == State.ALIVE && remoteInc == local.incarnation) {
//            // Heartbeat for existing state
//            local.roundsSinceLastHeard = 0;
//            if (local.state == State.SUSPECT) {
//                local.state = State.ALIVE; // Remote confirms it's alive, clear suspicion
//            }
//        }
//    }
//
//    private void sendTo(String target, byte[] data) {
//        try {
//            String[] parts = target.split(":");
//            InetAddress ip = InetAddress.getByName(parts[0]);
//            int port = Integer.parseInt(parts[1]) + 1000;
//            socket.send(new DatagramPacket(data, data.length, ip, port));
//        } catch (Exception ignored) {}
//    }
//
//    private void writeString(ByteBuffer buf, String s) {
//        byte[] b = s.getBytes();
//        buf.putInt(b.length);
//        buf.put(b);
//    }
//
//    private String readString(ByteBuffer buf) {
//        int len = buf.getInt();
//        byte[] b = new byte[len];
//        buf.get(b);
//        return new String(b);
//    }
//
//    public List<String> getAliveNodes() {
//        List<String> alive = new ArrayList<>();
//        alive.add(myAddress);
//        members.forEach((addr, info) -> {
//            if (info.state != State.DEAD) alive.add(addr);
//        });
//        return alive;
//    }
//}

package com.g7235289934.CPEN431.A7;

import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class EpidemicMembership {

    // === Adjusted Timing for faster detection during tests ===
    private static final long PROTOCOL_INTERVAL_MS = 1000;
    private static final int SUSPECT_THRESHOLD = 30;       // 8s silence = Suspect
    private static final int DEAD_THRESHOLD = 60;        // 18s silence = Dead
    private static final long STARTUP_GRACE_PERIOD_MS = 20000;
    private static final long DEFENSE_COOLDOWN_MS = 2000;

    private static final byte MSG_GOSSIP = 0x05;
    private static final int GOSSIP_FANOUT = 3;

    private enum State { ALIVE, SUSPECT, DEAD }

    private static class MemberInfo {
        State state;
        int incarnation;
        int roundsSinceLastHeard;
        int gossipCount;
        final InetAddress cachedIp;
        final int port;

        MemberInfo(String addr, State state, int incarnation) throws UnknownHostException {
            String[] parts = addr.split(":");
            this.cachedIp = InetAddress.getByName(parts[0]);
            this.port = Integer.parseInt(parts[1]) + 1000;
            this.state = state;
            this.incarnation = incarnation;
            this.roundsSinceLastHeard = 0;
            this.gossipCount = 0;
        }
    }

    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
    private final String myAddress;
    private final ConsistentHashRing hashRing;
    private final DatagramSocket socket;

    private int myIncarnation = 0;
    private long lastDefenseTime = 0;

    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
    private volatile boolean running = false;

    public EpidemicMembership(String myAddress, List<String> allNodes,
                              ConsistentHashRing hashRing, int udpPort) throws IOException {
        this.myAddress = myAddress;
        this.hashRing = hashRing;
        this.socket = new DatagramSocket(udpPort + 1000);

        for (String node : allNodes) {
            if (!node.equals(myAddress)) {
                try {
                    members.put(node, new MemberInfo(node, State.ALIVE, 0));
                } catch (UnknownHostException e) {
                    System.err.println("[ERROR] DNS Resolve failed: " + node);
                }
            }
        }
    }

    public void start() {
        running = true;
        Thread.ofVirtual().name("Gossip-Listener").start(this::listenLoop);
        scheduler.scheduleAtFixedRate(this::protocolRound, STARTUP_GRACE_PERIOD_MS,
                PROTOCOL_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running = false;
        scheduler.shutdownNow();
        socket.close();
    }

    private void protocolRound() {
        if (!running) return;



        // The Optimization: Only gossip if there is someone to talk to
        // We check for > 1 because 'members' always contains 'myAddress'
        if (members.size() <= 1) {
            return;
        }
        try {
            int suspectCount = 0;
            int deadCount = 0;



            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
                String addr = entry.getKey();
                if (addr.equals(myAddress)) continue;

                MemberInfo info = entry.getValue();
                info.roundsSinceLastHeard++;

                // 1. Transition ALIVE -> SUSPECT
                if (info.state == State.ALIVE && info.roundsSinceLastHeard >= SUSPECT_THRESHOLD) {
                    info.state = State.SUSPECT;
                    info.gossipCount = 0; // Ensure we start gossiping this "news"
                    System.err.println("[DEBUG] " + addr + " is now SUSPECT (Missed " + info.roundsSinceLastHeard + " rounds)");
                }

                // 2. Transition SUSPECT -> DEAD (This was the missing/broken part)
                // Use the DEAD_THRESHOLD explicitly here
                if (info.state == State.SUSPECT && info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
                    info.state = State.DEAD;
                    info.gossipCount = 0; // Ensure we spread the "death" news
                    hashRing.removeNode(addr); // Actually update the ring!
                    System.err.println("[DEBUG] " + addr + " is now DEAD - Removed from Ring");
                }

                // Statistics for your logs
                if (info.state == State.SUSPECT) suspectCount++;
                if (info.state == State.DEAD) deadCount++;
            }

            // Print your Status line so you can see the Ring shrinking
            System.err.println(String.format("[STATUS] Me: %s | Ring: %d | Suspect: %d | Dead: %d",
                    myAddress, hashRing.getPhysicalNodeCount(), suspectCount, deadCount));

            broadcastGossip();
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void broadcastGossip() {
        ByteBuffer buf = ByteBuffer.allocate(4096);
        buf.put(MSG_GOSSIP);
        writeString(buf, myAddress);
        buf.putInt(myIncarnation);

        // Gossip about nodes that changed state recently
        List<Map.Entry<String, MemberInfo>> gossipList = members.entrySet().stream()
                .filter(e -> e.getValue().state != State.ALIVE)
                .filter(e -> e.getValue().gossipCount < 15)
                .limit(20)
                .collect(Collectors.toList());

        buf.putInt(gossipList.size());
        for (Map.Entry<String, MemberInfo> entry : gossipList) {
            MemberInfo info = entry.getValue();
            writeString(buf, entry.getKey());
            buf.put((byte) info.state.ordinal());
            buf.putInt(info.incarnation);
            info.gossipCount++;
        }

        byte[] payload = Arrays.copyOf(buf.array(), buf.position());

        // Target ALIVE or SUSPECT nodes
        List<MemberInfo> targets = members.values().stream()
                .filter(m -> m.state != State.DEAD)
                .collect(Collectors.toList());
        Collections.shuffle(targets);

        int sent = 0;
        for (MemberInfo target : targets) {
            if (sent >= GOSSIP_FANOUT) break;
            sendDirect(target, payload);
            sent++;
        }
    }

    private void listenLoop() {
        byte[] buffer = new byte[8192];
        while (running) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                handleMessage(Arrays.copyOf(packet.getData(), packet.getLength()));
            } catch (Exception ignored) {}
        }
    }

    private void handleMessage(byte[] data) {
        ByteBuffer buf = ByteBuffer.wrap(data);
        if (buf.get() != MSG_GOSSIP) return;

        String senderAddr = readString(buf);
        int senderInc = buf.getInt();
        updateNodeState(senderAddr, State.ALIVE, senderInc);

        int numEntries = buf.getInt();
        for (int i = 0; i < numEntries; i++) {
            String nodeAddr = readString(buf);
            State remoteState = State.values()[buf.get()];
            int remoteInc = buf.getInt();

            if (nodeAddr.equals(myAddress)) {
                if (remoteState != State.ALIVE && remoteInc >= myIncarnation) {
                    myIncarnation = remoteInc + 1;
                    long now = System.currentTimeMillis();
                    if (now - lastDefenseTime > DEFENSE_COOLDOWN_MS) {
                        lastDefenseTime = now;
                        broadcastGossip();
                    }
                }
                continue;
            }
            updateNodeState(nodeAddr, remoteState, remoteInc);
        }
    }

    private void updateNodeState(String addr, State remoteState, int remoteInc) {
        if (addr.equals(myAddress)) return; // Never update yourself from others' gossip

        MemberInfo local = members.get(addr);
        if (local == null) return;

        // Rule 1: Higher incarnation always wins
        // Rule 2: If incarnations are equal, DEAD > SUSPECT > ALIVE
        boolean isNewer = (remoteInc > local.incarnation) ||
                (remoteInc == local.incarnation && remoteState.ordinal() > local.state.ordinal());

        if (isNewer) {
            State oldState = local.state;
            local.state = remoteState;
            local.incarnation = remoteInc;
            local.gossipCount = 0;

            if (remoteState == State.ALIVE) {
                local.roundsSinceLastHeard = 0;
                if (oldState == State.DEAD) {
                    hashRing.addNode(addr);
                    System.err.println("[DEBUG] RECOVERED: " + addr);
                }
            } else if (remoteState == State.DEAD && oldState != State.DEAD) {
                hashRing.removeNode(addr);
                System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP: " + addr);
            }
        } else if (remoteState == State.ALIVE && remoteInc == local.incarnation) {
            // This is a heartbeat for the current incarnation
            local.roundsSinceLastHeard = 0;
            if (local.state == State.SUSPECT) {
                local.state = State.ALIVE;
                System.err.println("[DEBUG] SUSPICION CLEARED: " + addr);
            }
        }
    }

    private void sendDirect(MemberInfo target, byte[] data) {
        try {
            socket.send(new DatagramPacket(data, data.length, target.cachedIp, target.port));
        } catch (Exception ignored) {}
    }

    private void writeString(ByteBuffer buf, String s) {
        byte[] b = s.getBytes();
        buf.putInt(b.length);
        buf.put(b);
    }

    private String readString(ByteBuffer buf) {
        int len = buf.getInt();
        byte[] b = new byte[len];
        buf.get(b);
        return new String(b);
    }
}