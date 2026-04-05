////
////
////package com.g23.CPEN431.A11;
////
////import com.google.protobuf.ByteString;
////
////import java.io.IOException;
////import java.net.*;
////import java.nio.ByteBuffer;
////import java.util.*;
////import java.util.concurrent.*;
////import java.util.stream.Collectors;
////
/////**
//// * SWIM-inspired epidemic membership protocol.
//// *
//// * Design:
//// *  - Heartbeat: every 200ms, broadcast "I'm alive" to HEARTBEAT_FANOUT random nodes
//// *    Each node tracks roundsSinceLastHeard in heartbeat-round units (200ms each)
//// *  - Dead detection: if a node misses DEAD_THRESHOLD heartbeat rounds (~15s), mark dead
//// *  - Gossip: every 1000ms, broadcast membership to GOSSIP_FANOUT nodes
//// *    Rumors (state changes) get top priority; random nodes fill the rest (anti-entropy)
//// *  - No suspect state, no indirect pinging
//// *
//// * AI was used in implementation
//// */
////public class EpidemicMembership {
////    private volatile boolean graceOver = false;
////
////    // ── Timing ────────────────────────────────────────────────────────────────
////    private static final long HEARTBEAT_INTERVAL_MS   = 200;   // heartbeat cadence
////    private static final long PROTOCOL_INTERVAL_MS    = 700;  // gossip round cadence
////    private static final long STARTUP_GRACE_PERIOD_MS = 20000; // wait before starting
////    private static final long DEFENSE_COOLDOWN_MS     = 2000;
////
////    // ── Failure detection ─────────────────────────────────────────────────────
////    // roundsSinceLastHeard is incremented every 200ms heartbeat round
////    // 75 missed rounds = ~15s of silence → mark DEAD
////    // With 0.25% packet loss, P(75 consecutive misses) ≈ 0.0025^75 ≈ impossible
////    private static final int DEAD_THRESHOLD = 150;
////
////    // ── Gossip / Heartbeat ────────────────────────────────────────────────────
////    private static final int GOSSIP_FANOUT      = 7;  // log2(80)
////    private static final int MAX_GOSSIP_ENTRIES = 45; // safe under MTU
////    private static final int RUMOR_TTL          = 20; // rounds to prioritize a rumor
////    private static final int HEARTBEAT_FANOUT   = 5;  // nodes pinged per 200ms heartbeat
////
////    // ── Message types ─────────────────────────────────────────────────────────
////    private static final byte MSG_GOSSIP    = 0x05;
////    private static final byte MSG_HEARTBEAT = 0x06;
////
////    // ── Internal state ────────────────────────────────────────────────────────
////    private enum NodeState { ALIVE, DEAD }
////
////
////    private static class MemberInfo {
////        volatile NodeState state;
////        volatile int       incarnation;
////        volatile int       roundsSinceLastHeard; // in heartbeat rounds (200ms each)
////        volatile int       gossipCount;
////        final InetAddress  cachedIp;
////        final int          port; // gossip port = base port + 1000
////
////        MemberInfo(String addr, NodeState state, int incarnation) throws UnknownHostException {
////            String[] parts = addr.split(":");
////            this.cachedIp    = InetAddress.getByName(parts[0]);
////            this.port        = Integer.parseInt(parts[1]) + 1000;
////            this.state       = state;
////            this.incarnation = incarnation;
////            this.roundsSinceLastHeard = 0;
////            this.gossipCount = 0;
////        }
////    }
////
////    // ── Rumor: a recent state-change that gets priority in gossip ─────────────
////    private static class Rumor {
////        final String    addr;
////        final NodeState state;
////        final int       incarnation;
////        int             ttl;
////
////        Rumor(String addr, NodeState state, int incarnation, int ttl) {
////            this.addr        = addr;
////            this.state       = state;
////            this.incarnation = incarnation;
////            this.ttl         = ttl;
////        }
////    }
////
////    // ── Fields ────────────────────────────────────────────────────────────────
////    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
////    private final ConcurrentLinkedQueue<Rumor>          rumors  = new ConcurrentLinkedQueue<>();
////
////    private final String             myAddress;
////    private final ConsistentHashRing hashRing;
////    private final DatagramSocket     socket;
////    private final KVStore          kvStore;
////    private final MigrationManager migrationManager;
////
////    private volatile int  myIncarnation   = 0;
////    private volatile long lastDefenseTime = 0;
////
////    // 2 threads: one for heartbeat task, one for gossip round
////    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(
////            2,
////            r -> {
////                Thread t = new Thread(r, "Membership-Scheduler");
////                t.setDaemon(true);
////                return t;
////            }
////    );
////
////    private volatile boolean running = false;
////
////    ;
////    // ── Constructor ───────────────────────────────────────────────────────────
////    public EpidemicMembership(String myAddress, List<String> allNodes,
////                              ConsistentHashRing hashRing, int udpPort, KVStore kvStore, MigrationManager migrationManager) throws IOException {
////        this.myAddress = myAddress;
////        this.hashRing  = hashRing;
////        this.socket    = new DatagramSocket(udpPort + 1000);
////        this.kvStore           = kvStore;
////        this.migrationManager  = migrationManager;
////
////        // Drain any stale packets from previous run
////        socket.setSoTimeout(1);
////        try {
////            byte[] drain = new byte[8192];
////            DatagramPacket p = new DatagramPacket(drain, drain.length);
////            while (true) socket.receive(p);
////        } catch (Exception ignored) {}
////        socket.setSoTimeout(0);
////
////        for (String node : allNodes) {
////            if (!node.equals(myAddress)) {
////                try {
////                    members.put(node, new MemberInfo(node, NodeState.ALIVE, 0));
////                } catch (UnknownHostException e) {
////                    System.err.println("[ERROR] DNS resolve failed: " + node);
////                }
////            }
////        }
////    }
////
////    // ── Lifecycle ─────────────────────────────────────────────────────────────
////    public void start() {
////        running = true;
////
////        // Daemon virtual thread: receives all incoming messages
////        Thread.ofVirtual()
////                .name("Gossip-Listener")
////                .start(this::listenLoop);
////
////        // Mark grace period over when tasks start
////        scheduler.schedule(
////                () -> graceOver = true,
////                STARTUP_GRACE_PERIOD_MS,
////                TimeUnit.MILLISECONDS
////        );
////
////        // Heartbeat task: send + tick counters every 200ms
////        scheduler.scheduleAtFixedRate(
////                this::heartbeatRound,
////                STARTUP_GRACE_PERIOD_MS,
////                HEARTBEAT_INTERVAL_MS,
////                TimeUnit.MILLISECONDS
////        );
////
////        // Gossip + failure-detection round: every 1000ms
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
////        socket.close();
////    }
////
////    // ── Public API ────────────────────────────────────────────────────────────
////
////    /**
////     * Returns count of nodes believed ALIVE including self.
////     * Called by the GetMembershipCount request handler.
////     */
////    public int getMembershipCount() {
////        long aliveCount = members.values().stream()
////                .filter(m -> m.state == NodeState.ALIVE)
////                .count();
////        return (int) aliveCount + 1; // +1 for self
////    }
////
////    // ── Heartbeat round (every 200ms) ─────────────────────────────────────────
////
////    /**
////     * 1. Increment roundsSinceLastHeard for all ALIVE nodes
////     * 2. Send a tiny heartbeat to HEARTBEAT_FANOUT random nodes
////     */
////    private void heartbeatRound() {
////        if (!running) return;
////
////        // Tick counters for all alive nodes
////        for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
////            if (entry.getKey().equals(myAddress)) continue;
////            MemberInfo info = entry.getValue();
////            if (info.state == NodeState.ALIVE) {
////                info.roundsSinceLastHeard++;
////            }
////        }
////
////        // Send heartbeat to random subset
////        ByteBuffer buf = ByteBuffer.allocate(64);
////        buf.put(MSG_HEARTBEAT);
////        writeString(buf, myAddress);
////        buf.putInt(myIncarnation);
////        byte[] payload = Arrays.copyOf(buf.array(), buf.position());
////
////        List<MemberInfo> targets = members.values().stream()
////                .filter(m -> m.state == NodeState.ALIVE)
////                .collect(Collectors.toList());
////        Collections.shuffle(targets);
////
////        int sent = 0;
////        for (MemberInfo target : targets) {
////            if (sent >= HEARTBEAT_FANOUT) break;
////            sendDirect(target, payload);
////            sent++;
////        }
////    }
////
////    // ── Protocol round (failure detection + gossip, every 1000ms) ─────────────
////    private void protocolRound() {
////        if (!running || members.isEmpty()) return;
////
////        try {
////            int deadCount = 0;
////
////            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
////                String addr = entry.getKey();
////                if (addr.equals(myAddress)) continue;
////
////                MemberInfo info = entry.getValue();
////                if (info.state == NodeState.DEAD) {
////                    deadCount++;
////                    continue;
////                }
////
////                // Mark dead if silent for DEAD_THRESHOLD heartbeat rounds
////                if (info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
////                    markDead(addr, info);
////                }
////
////                if (info.state == NodeState.DEAD) deadCount++;
////            }
////
////            System.err.printf("[STATUS] Me: %s | Ring: %d | Alive: %d | Dead: %d%n",
////                    myAddress,
////                    hashRing.getPhysicalNodeCount(),
////                    getMembershipCount(),
////                    deadCount);
////
////            broadcastGossip();
////
////        } catch (Exception e) {
////            e.printStackTrace();
////        }
////    }
////
////    private void markDead(String addr, MemberInfo info) {
////        synchronized (info) {
////            if (info.state == NodeState.DEAD) return;
////            info.state       = NodeState.DEAD;
////            info.gossipCount = 0;
////            hashRing.removeNode(addr);
////
////            addRumor(addr, NodeState.DEAD, info.incarnation);
////            System.err.println("[DEBUG] " + addr + " DEAD (missed " +
////                    info.roundsSinceLastHeard + " heartbeat rounds)");
////        }
////    }
////
////    // ── Rumor management ──────────────────────────────────────────────────────
////
////    /**
////     * Register a state change as a high-priority rumor.
////     * Rumors appear at the top of every gossip payload until TTL expires.
////     */
////    private void addRumor(String addr, NodeState state, int incarnation) {
////        rumors.removeIf(r -> r.addr.equals(addr));
////        rumors.add(new Rumor(addr, state, incarnation, RUMOR_TTL));
////    }
////
////    // ── Gossip broadcast (every 1000ms) ───────────────────────────────────────
////    private void broadcastGossip() {
////        ByteBuffer buf = ByteBuffer.allocate(4096);
////        buf.put(MSG_GOSSIP);
////        writeString(buf, myAddress);
////        buf.putInt(myIncarnation);
////
////        List<Map.Entry<String, MemberInfo>> gossipEntries = buildGossipList();
////
////        buf.putInt(gossipEntries.size());
////        for (Map.Entry<String, MemberInfo> entry : gossipEntries) {
////            MemberInfo info = entry.getValue();
////            writeString(buf, entry.getKey());
////            buf.put((byte) info.state.ordinal());
////            buf.putInt(info.incarnation);
////            info.gossipCount++;
////        }
////
////        byte[] payload = Arrays.copyOf(buf.array(), buf.position());
////
////        List<MemberInfo> targets = members.values().stream()
////                .filter(m -> m.state == NodeState.ALIVE)
////                .collect(Collectors.toList());
////        Collections.shuffle(targets);
////
////        int sent = 0;
////        for (MemberInfo target : targets) {
////            if (sent >= GOSSIP_FANOUT) break;
////            sendDirect(target, payload);
////            sent++;
////        }
////
////        // Decrement and expire rumor TTLs
////        rumors.forEach(r -> r.ttl--);
////        rumors.removeIf(r -> r.ttl <= 0);
////    }
////
////    /**
////     * Build gossip payload:
////     *  1. Active rumors first (recent state changes — top priority)
////     *  2. Random stable nodes to fill remaining slots (anti-entropy)
////     */
////    private List<Map.Entry<String, MemberInfo>> buildGossipList() {
////        Set<String> included = new HashSet<>();
////        List<Map.Entry<String, MemberInfo>> result = new ArrayList<>();
////
////        // Priority: rumors
////        for (Rumor rumor : rumors) {
////            if (result.size() >= MAX_GOSSIP_ENTRIES) break;
////            MemberInfo info = members.get(rumor.addr);
////            if (info != null && !included.contains(rumor.addr)) {
////                result.add(Map.entry(rumor.addr, info));
////                included.add(rumor.addr);
////            }
////        }
////
////        // Fill: random nodes for anti-entropy
////        List<Map.Entry<String, MemberInfo>> allEntries = new ArrayList<>(members.entrySet());
////        Collections.shuffle(allEntries);
////        for (Map.Entry<String, MemberInfo> entry : allEntries) {
////            if (result.size() >= MAX_GOSSIP_ENTRIES) break;
////            if (!included.contains(entry.getKey())) {
////                result.add(entry);
////            }
////        }
////
////        return result;
////    }
////
////    // ── Listen loop ───────────────────────────────────────────────────────────
////    private void listenLoop() {
////        byte[] buffer = new byte[8192];
////        while (running) {
////            try {
////                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
////                socket.receive(packet);
////                byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
////                Thread.ofVirtual()
////                        .start(() -> handleMessage(data));
////            } catch (SocketException e) {
////                if (running) e.printStackTrace();
////                break;
////            } catch (Exception ignored) {}
////        }
////    }
////
////    // ── Message handling ──────────────────────────────────────────────────────
////    private void handleMessage(byte[] data) {
////
////        if (!graceOver) return;
////        ByteBuffer buf = ByteBuffer.wrap(data);
////        byte msgType = buf.get();
////
////        if (msgType == MSG_HEARTBEAT) {
////            String senderAddr = readString(buf);
////            int    senderInc  = buf.getInt();
////            handleHeartbeat(senderAddr, senderInc);
////
////        } else if (msgType == MSG_GOSSIP) {
////            String senderAddr = readString(buf);
////            int    senderInc  = buf.getInt();
////            handleHeartbeat(senderAddr, senderInc);
////
////            int numEntries = buf.getInt();
////            for (int i = 0; i < numEntries; i++) {
////                String    nodeAddr    = readString(buf);
////                NodeState remoteState = NodeState.values()[buf.get()];
////                int       remoteInc   = buf.getInt();
////
////                if (nodeAddr.equals(myAddress)) {
////                    if (remoteState == NodeState.DEAD && remoteInc >= myIncarnation) {
////                        myIncarnation = remoteInc + 1;
////                        long now = System.currentTimeMillis();
////                        if (now - lastDefenseTime > DEFENSE_COOLDOWN_MS) {
////                            lastDefenseTime = now;
////                            broadcastGossip();
////                        }
////                    }
////                    continue;
////                }
////                updateNodeState(nodeAddr, remoteState, remoteInc);
////            }
////        }
////    }
////
////    /**
////     * Process a heartbeat signal from senderAddr.
////     * Resets roundsSinceLastHeard and recovers nodes that were marked dead.
////     */
////    private void handleHeartbeat(String senderAddr, int senderInc) {
////        if (senderAddr.equals(myAddress)) return;
////        MemberInfo info = members.get(senderAddr);
////        if (info == null) return;
////
////        info.roundsSinceLastHeard = 0;
////
////        if (senderInc > info.incarnation) {
////            info.incarnation = senderInc;
////        }
////
////        // Node was dead but is sending heartbeats again → recover
////        if (info.state == NodeState.DEAD) {
////            synchronized (info) {
////                if (info.state == NodeState.DEAD) {
////                    info.state       = NodeState.ALIVE;
////                    info.gossipCount = 0;
////                    recoverNode(senderAddr,  senderInc);
//////                    addRumor(senderAddr, NodeState.ALIVE, senderInc);
////                    System.err.println("[DEBUG] RECOVERED (heartbeat): " + senderAddr);
////                }
////            }
////        }
////    }
////
////    // ── State update (gossip merge) ───────────────────────────────────────────
////    private synchronized void updateNodeState(String addr, NodeState remoteState, int remoteInc) {
////        if (addr.equals(myAddress)) return;
////        MemberInfo local = members.get(addr);
////        if (local == null) return;
////
////        if (remoteInc < local.incarnation) return; // strictly older, ignore
////
////        if (remoteInc == local.incarnation) {
////            if (remoteState == NodeState.ALIVE) {
//////                local.roundsSinceLastHeard = 0;
////                if (local.state == NodeState.DEAD) {
////                    local.state       = NodeState.ALIVE;
////                    local.gossipCount = 0;
////                    recoverNode(addr, remoteInc);
//////                    addRumor(addr, NodeState.ALIVE, remoteInc);
////                    System.err.println("[DEBUG] RECOVERED (gossip): " + addr);
////                }
////            } else if (remoteState == NodeState.DEAD && local.state != NodeState.DEAD) {
////                local.state       = NodeState.DEAD;
////                local.gossipCount = 0;
////                hashRing.removeNode(addr);
////                addRumor(addr, NodeState.DEAD, remoteInc);
////                System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP: " + addr);
////            }
////            return;
////        }
////
////        // remoteInc > local → newer info always wins
////        NodeState oldState = local.state;
////        local.state       = remoteState;
////        local.incarnation = remoteInc;
////        local.gossipCount = 0;
////
////        if (remoteState == NodeState.ALIVE) {
////            local.roundsSinceLastHeard = 0;
////            if (oldState == NodeState.DEAD) {
////               recoverNode(addr, remoteInc);
////
//////                addRumor(addr, NodeState.ALIVE, remoteInc);
////                System.err.println("[DEBUG] RECOVERED (new inc): " + addr);
////            }
////        } else if (remoteState == NodeState.DEAD && oldState != NodeState.DEAD) {
////            hashRing.removeNode(addr);
////            addRumor(addr, NodeState.DEAD, remoteInc);
////            System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP (new inc): " + addr);
////        }
////    }
////
////    // ── Send helpers ──────────────────────────────────────────────────────────
////    private void sendDirect(MemberInfo target, byte[] data) {
////        try {
////            socket.send(new DatagramPacket(data, data.length, target.cachedIp, target.port));
////        } catch (Exception ignored) {}
////    }
////
////    // ── Buffer helpers ────────────────────────────────────────────────────────
////    private void writeString(ByteBuffer buf, String s) {
////        byte[] b = s.getBytes();
////        buf.putInt(b.length);
////        buf.put(b);
////    }
////
////
////    private String readString(ByteBuffer buf) {
////        int len = buf.getInt();
////        byte[] b = new byte[len];
////        buf.get(b);
////        return new String(b);
////    }
////
////    private void recoverNode(String addr, int incarnation) {
////        List<int[]> ranges = hashRing.addNodeAndGetMigrationRanges(addr);
////        addRumor(addr, NodeState.ALIVE, incarnation);
////        if (!ranges.isEmpty()) {
////            Map<ByteString, byte[]> toMigrate = kvStore.getKeysInRanges(ranges);
////            if (!toMigrate.isEmpty()) {
////                Thread.ofVirtual().start(() ->
////                        migrationManager.migrate(addr, toMigrate));
////            }
////        }
////    }
////}
//
//

package com.g23.CPEN431.A11;

import com.google.protobuf.ByteString;

import java.io.IOException;
import java.net.*;
import java.nio.ByteBuffer;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * SWIM-inspired epidemic membership protocol.
 *
 * Design:
 *  - Heartbeat: every 200ms, broadcast "I'm alive" to HEARTBEAT_FANOUT random nodes
 *    Each node tracks roundsSinceLastHeard in heartbeat-round units (200ms each)
 *  - Dead detection: if a node misses DEAD_THRESHOLD heartbeat rounds (~15s), mark dead
 *  - Gossip: every 1000ms, broadcast membership to GOSSIP_FANOUT nodes
 *    Rumors (state changes) get top priority; random nodes fill the rest (anti-entropy)
 *  - No suspect state, no indirect pinging
 *
 * AI was used in implementation
 */
public class EpidemicMembership {
    private volatile boolean graceOver = false;

    // ── Timing ────────────────────────────────────────────────────────────────
    private static final long HEARTBEAT_INTERVAL_MS   = 100;   // heartbeat cadence
    private static final long PROTOCOL_INTERVAL_MS    = 700;  // gossip round cadence
    private static final long STARTUP_GRACE_PERIOD_MS = 20000; // wait before starting
    private static final long DEFENSE_COOLDOWN_MS     = 2000;
    private static final long RECOVER_DEBOUNCE_MS = 3000;
    private static final long HEARTBEAT_DEAD_GOSSIP_GRACE_MS = 5000;

    // ── Failure detection ─────────────────────────────────────────────────────
    // roundsSinceLastHeard is incremented every 200ms heartbeat round
    // 75 missed rounds = ~15s of silence → mark DEAD
    // With 0.25% packet loss, P(75 consecutive misses) ≈ 0.0025^75 ≈ impossible
    private static final int DEAD_THRESHOLD = 100;

    // ── Gossip / Heartbeat ────────────────────────────────────────────────────
    private static final int GOSSIP_FANOUT      = 10;  // log2(80)
    private static final int MAX_GOSSIP_ENTRIES = 45; // safe under MTU
    private static final int RUMOR_TTL          = 20; // rounds to prioritize a rumor
    private static final int HEARTBEAT_FANOUT   = 7;  // nodes pinged per 200ms heartbeat

    // ── Message types ─────────────────────────────────────────────────────────
    private static final byte MSG_GOSSIP    = 0x05;
    private static final byte MSG_HEARTBEAT = 0x06;

    // ── Internal state ────────────────────────────────────────────────────────
    private enum NodeState { ALIVE, DEAD }



    private static class MemberInfo {
        volatile NodeState state;
        volatile int       incarnation;
        volatile int       roundsSinceLastHeard; // in heartbeat rounds (200ms each)
        volatile int       gossipCount;
        final InetAddress  cachedIp;
        final int          port;
        volatile long lastRecoverTime;// gossip port = base port + 1000
        volatile long lastHeartbeatTime;
        volatile boolean migrationInProgress = false;


        MemberInfo(String addr, NodeState state, int incarnation) throws UnknownHostException {
            String[] parts = addr.split(":");
            this.cachedIp    = InetAddress.getByName(parts[0]);
            this.port        = Integer.parseInt(parts[1]) + 1000;
            this.state       = state;
            this.incarnation = incarnation;
            this.roundsSinceLastHeard = 0;
            this.gossipCount = 0;
            this.lastRecoverTime = 0;
            this.lastHeartbeatTime = 0;
        }
    }

    // ── Rumor: a recent state-change that gets priority in gossip ─────────────
    private static class Rumor {
        final String    addr;
        final NodeState state;
        final int       incarnation;
        int             ttl;

        Rumor(String addr, NodeState state, int incarnation, int ttl) {
            this.addr        = addr;
            this.state       = state;
            this.incarnation = incarnation;
            this.ttl         = ttl;
        }
    }

    // ── Fields ────────────────────────────────────────────────────────────────
    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
    private final ConcurrentLinkedQueue<Rumor>          rumors  = new ConcurrentLinkedQueue<>();

    private final String             myAddress;
    private final ConsistentHashRing hashRing;
    private final DatagramSocket     socket;
    private final KVStore          kvStore;
    private final MigrationManager migrationManager;

    private volatile int  myIncarnation   = 0;
    private volatile long lastDefenseTime = 0;

    // 2 threads: one for heartbeat task, one for gossip round
//    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(
//            2,
//            r -> {
//                Thread t = new Thread(r, "Membership-Scheduler");
//                t.setDaemon(true);
//                return t;
//            }
//    );
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(
            2,
            r -> {
                Thread t = new Thread(r, "Membership-Scheduler");
                t.setDaemon(true);
//                t.setPriority(Thread.MAX_PRIORITY); // highest priority
                return t;
            }
    );

    private volatile boolean running = false;

    ;
    // ── Constructor ───────────────────────────────────────────────────────────
    public EpidemicMembership(String myAddress, List<String> allNodes,
                              ConsistentHashRing hashRing, int udpPort, KVStore kvStore, MigrationManager migrationManager) throws IOException {
        this.myAddress = myAddress;
        this.hashRing  = hashRing;
        this.socket    = new DatagramSocket(udpPort + 1000);
        this.kvStore           = kvStore;
        this.migrationManager  = migrationManager;

        // Drain any stale packets from previous run
        socket.setSoTimeout(1);
        try {
            byte[] drain = new byte[8192];
            DatagramPacket p = new DatagramPacket(drain, drain.length);
            while (true) socket.receive(p);
        } catch (Exception ignored) {}
        socket.setSoTimeout(0);

        for (String node : allNodes) {
            if (!node.equals(myAddress)) {
                try {
                    members.put(node, new MemberInfo(node, NodeState.ALIVE, 0));
                } catch (UnknownHostException e) {
                    System.err.println("[ERROR] DNS resolve failed: " + node);
                }
            }
        }
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────
    public void start() {
        running = true;

        // Daemon virtual thread: receives all incoming messages
//        Thread.ofVirtual()
//                .name("Gossip-Listener")
//
//                .start(this::listenLoop);
        Thread listenerThread = new Thread(this::listenLoop, "Gossip-Listener");
        listenerThread.setDaemon(true);
//        listenerThread.setPriority(Thread.MAX_PRIORITY);
        listenerThread.start();

        // Mark grace period over when tasks start
        scheduler.schedule(
                () -> graceOver = true,
                STARTUP_GRACE_PERIOD_MS,
                TimeUnit.MILLISECONDS
        );

        // Heartbeat task: send + tick counters every 200ms
        scheduler.scheduleAtFixedRate(
                this::heartbeatRound,
                STARTUP_GRACE_PERIOD_MS,
                HEARTBEAT_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );

        // Gossip + failure-detection round: every 1000ms
        scheduler.scheduleAtFixedRate(
                this::protocolRound,
                STARTUP_GRACE_PERIOD_MS,
                PROTOCOL_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    public void stop() {
        running = false;
        scheduler.shutdownNow();
        socket.close();
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Returns count of nodes believed ALIVE including self.
     * Called by the GetMembershipCount request handler.
     */
    public int getMembershipCount() {
        long aliveCount = members.values().stream()
                .filter(m -> m.state == NodeState.ALIVE)
                .count();
        return (int) aliveCount + 1; // +1 for self
    }

    // ── Heartbeat round (every 200ms) ─────────────────────────────────────────

    /**
     * 1. Increment roundsSinceLastHeard for all ALIVE nodes
     * 2. Send a tiny heartbeat to HEARTBEAT_FANOUT random nodes
     */
    private void heartbeatRound() {
        if (!running) return;

        // Tick counters for all alive nodes
        for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
            if (entry.getKey().equals(myAddress)) continue;
            MemberInfo info = entry.getValue();
            if (info.state == NodeState.ALIVE) {
                info.roundsSinceLastHeard++;
            }
        }

        // Send heartbeat to random subset
        ByteBuffer buf = ByteBuffer.allocate(64);
        buf.put(MSG_HEARTBEAT);
        writeString(buf, myAddress);
        buf.putInt(myIncarnation);
        byte[] payload = Arrays.copyOf(buf.array(), buf.position());

        List<MemberInfo> targets = members.values().stream()
                .filter(m -> m.state == NodeState.ALIVE)
                .collect(Collectors.toList());
        Collections.shuffle(targets);

        int sent = 0;
        for (MemberInfo target : targets) {
            if (sent >= HEARTBEAT_FANOUT) break;
            sendDirect(target, payload);
            sent++;
        }
    }

    // ── Protocol round (failure detection + gossip, every 1000ms) ─────────────
    private void protocolRound() {
        if (!running || members.isEmpty()) return;

        try {
            int deadCount = 0;

            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
                String addr = entry.getKey();
                if (addr.equals(myAddress)) continue;

                MemberInfo info = entry.getValue();
                if (info.state == NodeState.DEAD) {
                    deadCount++;
                    continue;
                }

                // Mark dead if silent for DEAD_THRESHOLD heartbeat rounds
                if (info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
                    markDead(addr, info);
                }

                if (info.state == NodeState.DEAD) deadCount++;
            }

            System.err.printf("[STATUS] Me: %s | Ring: %d | Alive: %d | Dead: %d%n",
                    myAddress,
                    hashRing.getPhysicalNodeCount(),
                    getMembershipCount(),
                    deadCount);

            broadcastGossip();

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private void markDead(String addr, MemberInfo info) {
        synchronized (info) {
            if (info.state == NodeState.DEAD) return;
            info.state       = NodeState.DEAD;
            info.gossipCount = 0;
//            hashRing.removeNode(addr);
            addRumor(addr, NodeState.DEAD, info.incarnation);
            System.err.println("[DEBUG] " + addr + " DEAD (missed " +
                    info.roundsSinceLastHeard + " heartbeat rounds)");
            reReplicateAfterDeath(addr);
        }
    }

    // ── Rumor management ──────────────────────────────────────────────────────

    /**
     * Register a state change as a high-priority rumor.
     * Rumors appear at the top of every gossip payload until TTL expires.
     */
    private void addRumor(String addr, NodeState state, int incarnation) {
        rumors.removeIf(r -> r.addr.equals(addr));
        rumors.add(new Rumor(addr, state, incarnation, RUMOR_TTL));
    }

    // ── Gossip broadcast (every 1000ms) ───────────────────────────────────────
    private void broadcastGossip() {
        ByteBuffer buf = ByteBuffer.allocate(4096);
        buf.put(MSG_GOSSIP);
        writeString(buf, myAddress);
        buf.putInt(myIncarnation);

        List<Map.Entry<String, MemberInfo>> gossipEntries = buildGossipList();

        buf.putInt(gossipEntries.size());
        for (Map.Entry<String, MemberInfo> entry : gossipEntries) {
            MemberInfo info = entry.getValue();
            writeString(buf, entry.getKey());
            buf.put((byte) info.state.ordinal());
            buf.putInt(info.incarnation);
            info.gossipCount++;
        }

        byte[] payload = Arrays.copyOf(buf.array(), buf.position());

        List<MemberInfo> targets = members.values().stream()
                .filter(m -> m.state == NodeState.ALIVE)
                .collect(Collectors.toList());
        Collections.shuffle(targets);

        int sent = 0;
        for (MemberInfo target : targets) {
            if (sent >= GOSSIP_FANOUT) break;
            sendDirect(target, payload);
            sent++;
        }

        // Decrement and expire rumor TTLs
        rumors.forEach(r -> r.ttl--);
        rumors.removeIf(r -> r.ttl <= 0);
    }

    /**
     * Build gossip payload:
     *  1. Active rumors first (recent state changes — top priority)
     *  2. Random stable nodes to fill remaining slots (anti-entropy)
     */
    private List<Map.Entry<String, MemberInfo>> buildGossipList() {
        Set<String> included = new HashSet<>();
        List<Map.Entry<String, MemberInfo>> result = new ArrayList<>();

        // Priority: rumors
        for (Rumor rumor : rumors) {
            if (result.size() >= MAX_GOSSIP_ENTRIES) break;
            MemberInfo info = members.get(rumor.addr);
            if (info != null && !included.contains(rumor.addr)) {
                result.add(Map.entry(rumor.addr, info));
                included.add(rumor.addr);
            }
        }

        // Fill: random nodes for anti-entropy
        List<Map.Entry<String, MemberInfo>> allEntries = new ArrayList<>(members.entrySet());
        Collections.shuffle(allEntries);
        for (Map.Entry<String, MemberInfo> entry : allEntries) {
            if (result.size() >= MAX_GOSSIP_ENTRIES) break;
            if (!included.contains(entry.getKey())) {
                result.add(entry);
            }
        }

        return result;
    }

    // ── Listen loop ───────────────────────────────────────────────────────────
    private void listenLoop() {
        byte[] buffer = new byte[8192];
        while (running) {
            try {
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
                Thread.ofVirtual()
                        .start(() -> handleMessage(data));
            } catch (SocketException e) {
                if (running) e.printStackTrace();
                break;
            } catch (Exception ignored) {}
        }
    }

    // ── Message handling ──────────────────────────────────────────────────────
    private void handleMessage(byte[] data) {

        if (!graceOver) return;
        ByteBuffer buf = ByteBuffer.wrap(data);
        byte msgType = buf.get();

        if (msgType == MSG_HEARTBEAT) {
            String senderAddr = readString(buf);
            int    senderInc  = buf.getInt();
            handleHeartbeat(senderAddr, senderInc);

        } else if (msgType == MSG_GOSSIP) {
            String senderAddr = readString(buf);
            int    senderInc  = buf.getInt();
            handleHeartbeat(senderAddr, senderInc);

            int numEntries = buf.getInt();
            for (int i = 0; i < numEntries; i++) {
                String    nodeAddr    = readString(buf);
                NodeState remoteState = NodeState.values()[buf.get()];
                int       remoteInc   = buf.getInt();

                if (nodeAddr.equals(myAddress)) {
                    if (remoteState == NodeState.DEAD && remoteInc >= myIncarnation) {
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
    }

    /**
     * Process a heartbeat signal from senderAddr.
     * Resets roundsSinceLastHeard and recovers nodes that were marked dead.
     */
    private void handleHeartbeat(String senderAddr, int senderInc) {
        if (senderAddr.equals(myAddress)) return;
        MemberInfo info = members.get(senderAddr);
        if (info == null) return;

        long now = System.currentTimeMillis();
        info.roundsSinceLastHeard = 0;
        info.lastHeartbeatTime = now;

        if (senderInc > info.incarnation) {
            info.incarnation = senderInc;
        }

        // Node was dead but is sending heartbeats again → recover
        if (info.state == NodeState.DEAD) {
            synchronized (info) {
                if (info.state == NodeState.DEAD) {
                    info.state       = NodeState.ALIVE;
                    info.gossipCount = 0;
                    recoverNode(senderAddr);
//                    addRumor(senderAddr, NodeState.ALIVE, senderInc);
                    System.err.println("[DEBUG] RECOVERED (heartbeat): " + senderAddr);
                }
            }
        }
    }

    // ── State update (gossip merge) ───────────────────────────────────────────
    private synchronized void updateNodeState(String addr, NodeState remoteState, int remoteInc) {
        if (addr.equals(myAddress)) return;
        MemberInfo local = members.get(addr);
        if (local == null) return;

        if (remoteInc < local.incarnation) return; // strictly older, ignore

        if (remoteInc == local.incarnation) {
            if (remoteState == NodeState.ALIVE) {
//                local.roundsSinceLastHeard = 0;
                if (local.state == NodeState.DEAD) {
                    local.state       = NodeState.ALIVE;
                    local.gossipCount = 0;
                    recoverNode(addr);
//                    addRumor(addr, NodeState.ALIVE, remoteInc);
                    System.err.println("[DEBUG] RECOVERED (gossip): " + addr);
                }
            } else if (remoteState == NodeState.DEAD && local.state != NodeState.DEAD) {
                if (shouldIgnoreDeadGossip(local)) {
                    return;
                }
                local.state       = NodeState.DEAD;
                local.gossipCount = 0;
                hashRing.removeNode(addr);
                addRumor(addr, NodeState.DEAD, remoteInc);
                System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP: " + addr);
            }
            return;
        }

        // remoteInc > local → newer info always wins
        NodeState oldState = local.state;
        local.state       = remoteState;
        local.incarnation = remoteInc;
        local.gossipCount = 0;

        if (remoteState == NodeState.ALIVE) {
            local.roundsSinceLastHeard = 0;
            if (oldState == NodeState.DEAD) {
                recoverNode(addr);

//                addRumor(addr, NodeState.ALIVE, remoteInc);
                System.err.println("[DEBUG] RECOVERED (new inc): " + addr);
            }
        } else if (remoteState == NodeState.DEAD && oldState != NodeState.DEAD) {
            if (shouldIgnoreDeadGossip(local)) {
                return;
            }
            hashRing.removeNode(addr);
            addRumor(addr, NodeState.DEAD, remoteInc);
            System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP (new inc): " + addr);
        }
    }

    private boolean shouldIgnoreDeadGossip(MemberInfo info) {
        long now = System.currentTimeMillis();
        if (now - info.lastRecoverTime < RECOVER_DEBOUNCE_MS) {
            return true;
        }
        return now - info.lastHeartbeatTime < HEARTBEAT_DEAD_GOSSIP_GRACE_MS;
    }

    // ── Send helpers ──────────────────────────────────────────────────────────
    private void sendDirect(MemberInfo target, byte[] data) {
        try {
            socket.send(new DatagramPacket(data, data.length, target.cachedIp, target.port));
        } catch (Exception ignored) {}
    }

    // ── Buffer helpers ────────────────────────────────────────────────────────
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



private void recoverNode(String addr) {
    MemberInfo info = members.get(addr);
    if (info == null) return;

    // Guard: only one migration at a time per node
    synchronized (info) {
        if (info.migrationInProgress) {
            System.err.println("[Recover] Migration already in progress for " + addr + ", skipping");
            return;
        }
        info.migrationInProgress = true;
    }


    Thread.ofVirtual().start(() -> {
        try {
            long start = System.currentTimeMillis();
            while (isAlive(addr)) {
                List<int[]> ranges = hashRing.getMigrationRanges(addr);
                Map<ByteString, byte[]> toMigrate = kvStore.getKeysInRanges(ranges);


                if (toMigrate.isEmpty() || migrationManager.migrateBlocking(addr, toMigrate)) {
                    synchronized (info) {
                        if (isAlive(addr) && !hashRing.containsNode(addr)) {
                            hashRing.addNode(addr);
                        }
                    }
                    Thread.ofVirtual().start(() -> refreshReplicasForNode(addr));
                    System.err.println("[Recover] " + addr + " added to ring after " +
                            (System.currentTimeMillis() - start) + "ms");
                    return;
                }
                // migration failed, retry after 2s
                Thread.sleep(2000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            // Always clear the guard so future rejoins work
            MemberInfo info2 = members.get(addr);
            if (info2 != null) info2.migrationInProgress = false;
        }
    });
}


    private void reReplicateAfterDeath(String deadNode) {
        Map<ByteString, byte[]> myKeys = kvStore.getAllEntries();

        // Step 1: BEFORE removing dead node, choose one deterministic surviving
        // sender per key: the first surviving replica in the old replica order.
        Map<ByteString, byte[]> keysToReReplicate = new HashMap<>();
        Map<ByteString, List<String>> oldReplicaSets = new HashMap<>();

        for (Map.Entry<ByteString, byte[]> entry : myKeys.entrySet()) {
            byte[] keyBytes = entry.getKey().toByteArray();
            List<String> oldReplicas = hashRing.getReplicaNodes(keyBytes, 4);
            if (!oldReplicas.contains(deadNode) || !oldReplicas.contains(myAddress)) {
                continue;
            }

            String chosenSender = null;
            for (String replica : oldReplicas) {
                if (!replica.equals(deadNode)) {
                    chosenSender = replica;
                    break;
                }
            }

            if (myAddress.equals(chosenSender)) {
                keysToReReplicate.put(entry.getKey(), entry.getValue());
                oldReplicaSets.put(entry.getKey(), oldReplicas);
            }
        }

        // Step 2: Remove dead node from ring
        hashRing.removeNode(deadNode);

        // Step 3: Find new replicas and batch by target
        Map<String, Map<ByteString, byte[]>> batches = new HashMap<>();

        for (Map.Entry<ByteString, byte[]> entry : keysToReReplicate.entrySet()) {
            byte[] keyBytes = entry.getKey().toByteArray();
            List<String> newReplicas = hashRing.getReplicaNodes(keyBytes, 4);
            List<String> oldReplicas = oldReplicaSets.get(entry.getKey());

            // Find who is new (in new set but not in old set)
            for (String replica : newReplicas) {
                if (!oldReplicas.contains(replica)
                        && !replica.equals(myAddress)
                        && isAlive(replica)
                        && !isPending(replica)) {
                    batches.computeIfAbsent(replica, k -> new HashMap<>())
                            .put(entry.getKey(), entry.getValue());
                }
            }
        }

        // Step 4: Send batches via migration (TCP, reliable)
        for (Map.Entry<String, Map<ByteString, byte[]>> batch : batches.entrySet()) {
            String target = batch.getKey();
            Map<ByteString, byte[]> keys = batch.getValue();
            System.err.println("[ReReplicate] Sending " + keys.size()
                    + " keys to " + target + " after " + deadNode + " died");
            Thread.ofVirtual().start(() ->
                    migrationManager.sendCopy(target, keys));
        }

        System.err.println("[ReReplicate] Done. Processed " + keysToReReplicate.size()
                + " keys, " + batches.size() + " target nodes");
    }

    private void refreshReplicasForNode(String rejoinedNode) {
        try { Thread.sleep(5000); } catch (InterruptedException e) { return; }

        if (!isAlive(rejoinedNode)) {
            return;
        }

        Map<ByteString, byte[]> myKeys = kvStore.getAllEntries();
        Map<ByteString, byte[]> toSend = new HashMap<>();

        for (Map.Entry<ByteString, byte[]> entry : myKeys.entrySet()) {
            byte[] keyBytes = entry.getKey().toByteArray();
            String primary = hashRing.getNode(keyBytes);

            // Only primaries refresh backup copies after a rejoin.
            if (!myAddress.equals(primary)) continue;

            List<String> replicas = hashRing.getReplicaNodes(keyBytes, 4);
            if (replicas.contains(rejoinedNode)) {
                toSend.put(entry.getKey(), entry.getValue());
            }
        }

        if (!toSend.isEmpty()) {
            System.err.println("[RefreshReplica] Sending " + toSend.size()
                    + " keys to rejoined node " + rejoinedNode);
            migrationManager.sendCopy(rejoinedNode, toSend);
        }
    }

    public boolean isAlive(String addr) {
        MemberInfo info = members.get(addr);
        return info != null && info.state == NodeState.ALIVE;
    }
    boolean isPending(String addr) {
        MemberInfo info = members.get(addr);
        if (info == null) return false;


        // Migration still running → pending
        if (info.migrationInProgress) return true;

        return false;
    }


}
