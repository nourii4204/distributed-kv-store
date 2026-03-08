//
//
//package com.g23.CPEN431.A7;
//
//import java.io.IOException;
//import java.net.*;
//import java.nio.ByteBuffer;
//import java.util.*;
//import java.util.concurrent.*;
//import java.util.stream.Collectors;
//
//public class EpidemicMembership {
//
//    // AI was used  ===
//    private static final long HEARTBEAT_INTERVAL = 200;
//    private static final long PROTOCOL_INTERVAL_MS = 1000;
//    private static final int SUSPECT_THRESHOLD =15;       // 8s silence = Suspect
//    private static final int DEAD_THRESHOLD = 30;        // 18s silence = Dead
//    private static final long STARTUP_GRACE_PERIOD_MS = 20000;
//    private static final long DEFENSE_COOLDOWN_MS = 2000;
//
//    private static final byte MSG_GOSSIP = 0x05;
//    private static final byte MSG_HEART = 0x06;
////    private static final int GOSSIP_FANOUT = 8;
//    private static final int GOSSIP_FANOUT = 7; //for 80 nodes
//
//    private enum State { ALIVE, SUSPECT, DEAD }
//
//    private static class MemberInfo {
//        State state;
//        int incarnation;
//        int roundsSinceLastHeard;
//        int gossipCount;
//        final InetAddress cachedIp;
//        final int port;
//
//        MemberInfo(String addr, State state, int incarnation) throws UnknownHostException {
//            String[] parts = addr.split(":");
//            this.cachedIp = InetAddress.getByName(parts[0]);
//            this.port = Integer.parseInt(parts[1]) + 1000;
//            this.state = state;
//            this.incarnation = incarnation;
//            this.roundsSinceLastHeard = 0;
//            this.gossipCount = 0;
//        }
//    }
//
//    private final ConcurrentHashMap<String, MemberInfo> members = new ConcurrentHashMap<>();
//    private final String myAddress;
//    private final ConsistentHashRing hashRing;
//    private final DatagramSocket socket;
//
//    private int myIncarnation = 0;
//    private long lastDefenseTime = 0;
//
//    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(1);
//    private volatile boolean running = false;
//
//    public EpidemicMembership(String myAddress, List<String> allNodes,
//                              ConsistentHashRing hashRing, int udpPort) throws IOException {
//        this.myAddress = myAddress;
//        this.hashRing = hashRing;
//        this.socket = new DatagramSocket(udpPort + 1000);
//
//        for (String node : allNodes) {
//            if (!node.equals(myAddress)) {
//                try {
//                    members.put(node, new MemberInfo(node, State.ALIVE, 0));
//                } catch (UnknownHostException e) {
//                    System.err.println("[ERROR] DNS Resolve failed: " + node);
//                }
//            }
//        }
//    }
//
//    public void start() {
//        running = true;
//        Thread.ofVirtual().name("Gossip-Listener").start(this::listenLoop);
//        scheduler.scheduleAtFixedRate(this::protocolRound, STARTUP_GRACE_PERIOD_MS,
//                PROTOCOL_INTERVAL_MS, TimeUnit.MILLISECONDS);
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
//        // The Optimization: Only gossip if there is someone to talk to
//        // We check for > 1 because 'members' always contains 'myAddress'
//        if (members.size() <= 1) {
//            return;
//        }
//        try {
//            int suspectCount = 0;
//            int deadCount = 0;
//
//
//
//            for (Map.Entry<String, MemberInfo> entry : members.entrySet()) {
//                String addr = entry.getKey();
//                if (addr.equals(myAddress)) continue;
//
//                MemberInfo info = entry.getValue();
//                info.roundsSinceLastHeard++;
//
//                // 1. Transition ALIVE -> SUSPECT
//                if (info.state == State.ALIVE && info.roundsSinceLastHeard >= SUSPECT_THRESHOLD) {
//                    info.state = State.SUSPECT;
//                    info.gossipCount = 0; // Ensure we start gossiping this "news"
//                    System.err.println("[DEBUG] " + addr + " is now SUSPECT (Missed " + info.roundsSinceLastHeard + " rounds)");
//                }
//
//                // 2. Transition SUSPECT -> DEAD (This was the missing/broken part)
//                // Use the DEAD_THRESHOLD explicitly here
//                if (info.state == State.SUSPECT && info.roundsSinceLastHeard >= DEAD_THRESHOLD) {
//                    info.state = State.DEAD;
//                    info.gossipCount = 0; // Ensure we spread the "death" news
//                    hashRing.removeNode(addr); // Actually update the ring!
//                    System.err.println("[DEBUG] " + addr + " is now DEAD - Removed from Ring");
//                }
//
//                // Statistics for your logs
//                if (info.state == State.SUSPECT) suspectCount++;
//                if (info.state == State.DEAD) deadCount++;
//            }
//
//            // Print your Status line so you can see the Ring shrinking
//            System.err.println(String.format("[STATUS] Me: %s | Ring: %d | Suspect: %d | Dead: %d",
//                    myAddress, hashRing.getPhysicalNodeCount(), suspectCount, deadCount));
//
//            broadcastGossip();
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//    }
//
//    private void broadcastGossip() {
//        ByteBuffer buf = ByteBuffer.allocate(4096);
//        buf.put(MSG_GOSSIP);
//        writeString(buf, myAddress);
//        buf.putInt(myIncarnation);
//
//        // Gossip about nodes that changed state recently
//        List<Map.Entry<String, MemberInfo>> gossipList = members.entrySet().stream()
////                .filter(e -> e.getValue().state != State.ALIVE)
//                .sorted((a,b) -> b.getValue().state.ordinal() - a.getValue().state.ordinal())
//                .filter(e -> e.getValue().gossipCount < 30)
//                .limit(40)
//                .collect(Collectors.toList());
//
//        buf.putInt(gossipList.size());
//        for (Map.Entry<String, MemberInfo> entry : gossipList) {
//            MemberInfo info = entry.getValue();
//            writeString(buf, entry.getKey());
//            buf.put((byte) info.state.ordinal());
//            buf.putInt(info.incarnation);
//            info.gossipCount++;
//        }
//
//        byte[] payload = Arrays.copyOf(buf.array(), buf.position());
//
//        // Target ALIVE or SUSPECT nodes
//        List<MemberInfo> targets = members.values().stream()
//                .filter(m -> m.state != State.DEAD)
//                .collect(Collectors.toList());
//        Collections.shuffle(targets);
//
//        int sent = 0;
//        for (MemberInfo target : targets) {
//            if (sent >= GOSSIP_FANOUT) break;
//            sendDirect(target, payload);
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
//        updateNodeState(senderAddr, State.ALIVE, senderInc);
//
//        int numEntries = buf.getInt();
//        for (int i = 0; i < numEntries; i++) {
//            String nodeAddr = readString(buf);
//            State remoteState = State.values()[buf.get()];
//            int remoteInc = buf.getInt();
//
//            if (nodeAddr.equals(myAddress)) {
//                if (remoteState != State.ALIVE && remoteInc >= myIncarnation) {
//                    myIncarnation = remoteInc + 1;
//                    long now = System.currentTimeMillis();
//                    if (now - lastDefenseTime > DEFENSE_COOLDOWN_MS) {
//                        lastDefenseTime = now;
//                        broadcastGossip();
//                    }
//                }
//                continue;
//            }
//            updateNodeState(nodeAddr, remoteState, remoteInc);
//        }
//    }
//
//    private synchronized void updateNodeState(String addr, State remoteState, int remoteInc) {
//        if (addr.equals(myAddress)) return; // Never update yourself from others' gossip
//
//        MemberInfo local = members.get(addr);
//        if (local == null) return;
//
//        // Rule 1: Higher incarnation always wins
//        // Rule 2: If incarnations are equal, DEAD > SUSPECT > ALIVE
//        boolean isNewer = (remoteInc > local.incarnation) ||
//                (remoteInc == local.incarnation && remoteState.ordinal() > local.state.ordinal());
//
//        if (isNewer) {
//            State oldState = local.state;
//            local.state = remoteState;
//            local.incarnation = remoteInc;
//            local.gossipCount = 0;
//
//            if (remoteState == State.ALIVE) {
//                local.roundsSinceLastHeard = 0;
//                if (oldState == State.DEAD) {
//                    hashRing.addNode(addr);
//                    local.gossipCount = 0;
//                    System.err.println("[DEBUG] RECOVERED: " + addr);
//                }
//            } else if (remoteState == State.DEAD && oldState != State.DEAD) {
//                hashRing.removeNode(addr);
//                System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP: " + addr);
//            }
//        } else if (remoteState == State.ALIVE && remoteInc == local.incarnation) {
//            // This is a heartbeat for the current incarnation
//            local.roundsSinceLastHeard = 0;
//            if (local.state == State.SUSPECT) {
//                local.state = State.ALIVE;
//                System.err.println("[DEBUG] SUSPICION CLEARED: " + addr);
//            }
//        }
//    }
//
//    private void sendDirect(MemberInfo target, byte[] data) {
//        try {
//            socket.send(new DatagramPacket(data, data.length, target.cachedIp, target.port));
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
//}
//
//
//
//
//

package com.g23.CPEN431.A7;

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
    private static final long HEARTBEAT_INTERVAL_MS   = 200;   // heartbeat cadence
    private static final long PROTOCOL_INTERVAL_MS    = 1000;  // gossip round cadence
    private static final long STARTUP_GRACE_PERIOD_MS = 20000; // wait before starting
    private static final long DEFENSE_COOLDOWN_MS     = 2000;

    // ── Failure detection ─────────────────────────────────────────────────────
    // roundsSinceLastHeard is incremented every 200ms heartbeat round
    // 75 missed rounds = ~15s of silence → mark DEAD
    // With 0.25% packet loss, P(75 consecutive misses) ≈ 0.0025^75 ≈ impossible
    private static final int DEAD_THRESHOLD = 150;

    // ── Gossip / Heartbeat ────────────────────────────────────────────────────
    private static final int GOSSIP_FANOUT      = 7;  // log2(80)
    private static final int MAX_GOSSIP_ENTRIES = 45; // safe under MTU
    private static final int RUMOR_TTL          = 20; // rounds to prioritize a rumor
    private static final int HEARTBEAT_FANOUT   = 5;  // nodes pinged per 200ms heartbeat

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
        final int          port; // gossip port = base port + 1000

        MemberInfo(String addr, NodeState state, int incarnation) throws UnknownHostException {
            String[] parts = addr.split(":");
            this.cachedIp    = InetAddress.getByName(parts[0]);
            this.port        = Integer.parseInt(parts[1]) + 1000;
            this.state       = state;
            this.incarnation = incarnation;
            this.roundsSinceLastHeard = 0;
            this.gossipCount = 0;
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

    private volatile int  myIncarnation   = 0;
    private volatile long lastDefenseTime = 0;

    // 2 threads: one for heartbeat task, one for gossip round
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(
            2,
            r -> {
                Thread t = new Thread(r, "Membership-Scheduler");
                t.setDaemon(true);
                return t;
            }
    );

    private volatile boolean running = false;

    // ── Constructor ───────────────────────────────────────────────────────────
    public EpidemicMembership(String myAddress, List<String> allNodes,
                              ConsistentHashRing hashRing, int udpPort) throws IOException {
        this.myAddress = myAddress;
        this.hashRing  = hashRing;
        this.socket    = new DatagramSocket(udpPort + 1000);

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
        Thread.ofVirtual()
                .name("Gossip-Listener")
                .start(this::listenLoop);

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
            hashRing.removeNode(addr);
            addRumor(addr, NodeState.DEAD, info.incarnation);
            System.err.println("[DEBUG] " + addr + " DEAD (missed " +
                    info.roundsSinceLastHeard + " heartbeat rounds)");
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

        info.roundsSinceLastHeard = 0;

        if (senderInc > info.incarnation) {
            info.incarnation = senderInc;
        }

        // Node was dead but is sending heartbeats again → recover
        if (info.state == NodeState.DEAD) {
            synchronized (info) {
                if (info.state == NodeState.DEAD) {
                    info.state       = NodeState.ALIVE;
                    info.gossipCount = 0;
                    hashRing.addNode(senderAddr);
                    addRumor(senderAddr, NodeState.ALIVE, senderInc);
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
                    hashRing.addNode(addr);
                    addRumor(addr, NodeState.ALIVE, remoteInc);
                    System.err.println("[DEBUG] RECOVERED (gossip): " + addr);
                }
            } else if (remoteState == NodeState.DEAD && local.state != NodeState.DEAD) {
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
                hashRing.addNode(addr);
                addRumor(addr, NodeState.ALIVE, remoteInc);
                System.err.println("[DEBUG] RECOVERED (new inc): " + addr);
            }
        } else if (remoteState == NodeState.DEAD && oldState != NodeState.DEAD) {
            hashRing.removeNode(addr);
            addRumor(addr, NodeState.DEAD, remoteInc);
            System.err.println("[DEBUG] MARKED DEAD FROM GOSSIP (new inc): " + addr);
        }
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
}
