//////
//////
////package com.g23.CPEN431.A11;
//////
//////import com.google.protobuf.ByteString;
//////
//////import java.io.*;
//////import java.net.*;
//////import java.nio.channels.DatagramChannel;
//////import java.util.*;
//////import java.util.concurrent.*;
//////import java.util.concurrent.atomic.AtomicInteger;
//////import java.util.concurrent.atomic.AtomicLong;
//////
///////**
////// * Handles UDP-based replication for RF=4.
////// *
////// * Design:
////// *  - Primary sends replica writes to backups via UDP on port + 4000
////// *  - Backups apply write and send ACK back to primary's replica port
////// *  - Primary waits for 2/3 ACKs (quorum) before telling client SUCCESS
////// *  - Up to 3 retry attempts if packets are lost
////// *  - Send socket pool to avoid contention on concurrent sends
////// *
////// * Wire format (primary → backup):
////// *  byte    MSG_REPLICA_WRITE (0xFE)
////// *  long    replicationId
////// *  int     primaryAckPort  (port + 4000, so backup knows where to ACK)
////// *  byte    command         (0x01=PUT, 0x03=DELETE)
////// *  int     keyLen
////// *  bytes   key
////// *  int     valLen          (PUT only)
////// *  bytes   val             (PUT only, already has 4-byte version prefix)
////// *
////// * Wire format (backup → primary):
////// *  byte    MSG_REPLICA_ACK (0xFF)
////// *  long    replicationId
////// *
////// * AI was used in implementation
////// */
//////public class ReplicaManager {
//////
//////    // ── Constants ─────────────────────────────────────────────────────────────
//////    public  static final int  REPLICA_PORT_OFFSET    = 4000;
//////    private static final byte MSG_REPLICA_WRITE      = (byte) 0xFE;
//////    private static final byte MSG_REPLICA_ACK        = (byte) 0xFF;
//////    private static final int  REPLICATION_TIMEOUT_MS = 300;  // total budget
//////    private static final int  MAX_ATTEMPTS           = 2;    // retries
//////    private static final int  NUM_SEND_SOCKETS       = 8;
//////    private static final int  SOCKET_BUF_SIZE        = 4 * 1024 * 1024;
//////    private final ThreadLocal<byte[]> ackBuf = ThreadLocal.withInitial(() -> new byte[9]);
//////
//////    // ── Fields ────────────────────────────────────────────────────────────────
//////    private final int     port;
//////    private final KVStore store;
//////
//////    // dedicated receive socket — one thread listens here
//////
//////
//////    // send socket pool — avoids synchronized bottleneck on single socket
//////    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
//////    private final AtomicInteger    sendRobin   = new AtomicInteger(0);
//////
//////    // pending replication tracking
//////    private final ConcurrentHashMap<Long, CountDownLatch> pendingLatches
//////            = new ConcurrentHashMap<>();
//////    private final ConcurrentHashMap<Long, AtomicInteger> pendingSuccesses
//////            = new ConcurrentHashMap<>();
//////    private final AtomicLong repIdGen = new AtomicLong(0);
//////
//////    private volatile boolean running = false;
//////    private static final int NUM_RECEIVERS = 8;
//////    private final ExecutorService receiverExecutor =
//////            Executors.newFixedThreadPool(NUM_RECEIVERS);
//////
//////    // ── Constructor ───────────────────────────────────────────────────────────
//////    public ReplicaManager(int port, KVStore store) throws IOException {
//////        this.port  = port;
//////        this.store = store;
//////
//////        // send socket pool only — receive sockets created per thread
//////        for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
//////            sendSockets[i] = new DatagramSocket();
//////            sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
//////        }
//////    }
//////
//////    // ── Lifecycle ─────────────────────────────────────────────────────────────
//////
//////
//////
//////
//////    public void start() {
//////        running = true;
//////        for (int i = 0; i < NUM_RECEIVERS; i++) {
//////            receiverExecutor.submit(this::receiveLoop);
//////        }
//////        System.err.println("[ReplicaManager] Listening on port " + (port + WRITE_PORT_OFFSET));
//////    }
//////
//////    public void stop() {
//////        running = false;
//////        receiverExecutor.shutdownNow();
//////        backupSockets.values().forEach(DatagramSocket::close);
//////        backupSockets.clear();
//////        for (DatagramSocket s : ackSendSockets) {
//////            if (s != null) s.close();
//////        }
//////    }
//////
////////    private void receiveLoop() {
////////        // each thread gets its own socket bound to same port via SO_REUSEPORT
////////        try {
////////            DatagramChannel channel = DatagramChannel.open();
////////            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
////////            channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
////////            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
////////            DatagramSocket recvSocket = channel.socket();
////////
////////            byte[] buf = new byte[16000];
////////            while (running) {
////////                try {
////////                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
////////                    recvSocket.receive(packet);
////////
////////                    byte[] data        = Arrays.copyOf(packet.getData(), packet.getLength());
////////                    InetAddress sender = packet.getAddress();
////////                    int senderPort     = packet.getPort();
////////
////////                    if (data.length > 0 && data[0] == MSG_REPLICA_ACK) {
////////                        // handle ACK inline — fast path
////////                        try {
////////                            DataInputStream in = new DataInputStream(
////////                                    new ByteArrayInputStream(data));
////////                            in.readByte(); // consume msgType
////////                            long repId = in.readLong();
////////                            AtomicInteger successes = pendingSuccesses.get(repId);
////////                            CountDownLatch latch    = pendingLatches.get(repId);
////////                            if (successes != null && latch != null) {
////////                                successes.incrementAndGet();
////////                                latch.countDown();
////////                            }
////////                        } catch (Exception ignored) {}
////////                    } else {
////////                        // replica write — dispatch to virtual thread
//////////                        Thread.ofVirtual().start(() -> handlePacket(data, sender, senderPort));
////////                        handlePacket(data, sender, senderPort);
////////                    }
////////
////////                } catch (Exception ignored) {}
////////            }
////////        } catch (Exception e) {
////////            if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
////////        }
////////    }
//////private void receiveLoop() {
//////    try {
//////        DatagramChannel channel = DatagramChannel.open();
//////        channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
//////        channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
//////        channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
//////        DatagramSocket recvSocket = channel.socket();
//////
//////        byte[] buf = new byte[16384]; // Reusable buffer
//////        DatagramPacket packet = new DatagramPacket(buf, buf.length);
//////
//////        while (running) {
//////            try {
//////                recvSocket.receive(packet);
//////                int len = packet.getLength();
//////                if (len < 1) continue;
//////
//////                byte msgType = buf[0];
//////
//////                if (msgType == MSG_REPLICA_ACK) {
//////                    // Fast path: Extract long (8 bytes) manually from buf[1...8]
//////                    long repId = ((((long) buf[1] & 0xff) << 56) | (((long) buf[2] & 0xff) << 48) |
//////                            (((long) buf[3] & 0xff) << 40) | (((long) buf[4] & 0xff) << 32) |
//////                            (((long) buf[5] & 0xff) << 24) | (((long) buf[6] & 0xff) << 16) |
//////                            (((long) buf[7] & 0xff) <<  8) | (((long) buf[8] & 0xff)));
//////
//////                    CountDownLatch latch = pendingLatches.get(repId);
//////                    if (latch != null) {
//////                        pendingSuccesses.get(repId).incrementAndGet();
//////                        latch.countDown();
//////                    }
//////
//////                } else if (msgType == MSG_REPLICA_WRITE) {
//////                    // Logic: Parse the write directly from 'buf' without DataInputStream
//////                    // and apply to 'store'.
//////                    handleWriteInline(buf, len, packet.getAddress());
//////                }
//////            } catch (Exception ignored) {}
//////        }
//////    } catch (Exception e) {
//////        if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
//////    }
//////}
//////
//////    private void handleWriteInline(byte[] buf, int len, InetAddress sender) {
//////        try {
//////            // buf[0] = msgType (already read)
//////            // buf[1..8] = repId
//////            long repId = ((((long) buf[1] & 0xff) << 56) | (((long) buf[2] & 0xff) << 48) |
//////                    (((long) buf[3] & 0xff) << 40) | (((long) buf[4] & 0xff) << 32) |
//////                    (((long) buf[5] & 0xff) << 24) | (((long) buf[6] & 0xff) << 16) |
//////                    (((long) buf[7] & 0xff) <<  8) | (((long) buf[8] & 0xff)));
//////
//////            // buf[9..12] = primaryPort
//////            int primaryPort = (((int) buf[9]  & 0xff) << 24) |
//////                    (((int) buf[10] & 0xff) << 16) |
//////                    (((int) buf[11] & 0xff) <<  8) |
//////                    (((int) buf[12] & 0xff));
//////
//////            // buf[13] = command
//////            byte command = buf[13];
//////
//////            // buf[14..17] = keyLen
//////            int keyLen = (((int) buf[14] & 0xff) << 24) |
//////                    (((int) buf[15] & 0xff) << 16) |
//////                    (((int) buf[16] & 0xff) <<  8) |
//////                    (((int) buf[17] & 0xff));
//////
//////            // buf[18..18+keyLen] = key
//////            ByteString key = ByteString.copyFrom(buf, 18, keyLen);
//////
//////            int offset = 18 + keyLen;
//////
//////            if (command == 0x01) {
//                // buf[offset..offset+3] = valLen
//////                int valLen = (((int) buf[offset]   & 0xff) << 24) |
//////                        (((int) buf[offset+1] & 0xff) << 16) |
//////                        (((int) buf[offset+2] & 0xff) <<  8) |
//////                        (((int) buf[offset+3] & 0xff));
//////                offset += 4;
//////                // val is already in buf — wrap directly, no copy
//////                byte[] val = new byte[valLen];
//////                System.arraycopy(buf, offset, val, 0, valLen);
//////                store.replicaPut(key, val);
//////
//////            } else if (command == 0x03) {
//////                store.replicaDelete(key);
//////            }
//////
//////            // send ACK — reuse a pre-allocated ack buffer
//////            sendAck(repId, sender, primaryPort);
//////
//////        } catch (Exception e) {
//////            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
//////        }
//////    }
//////
//////    // ── Receive loop ──────────────────────────────────────────────────────────
////////    private void receiveLoop() {
////////        byte[] buf = new byte[16000];
////////        while (running) {
////////            try {
////////                DatagramPacket packet = new DatagramPacket(buf, buf.length);
////////                recvSocket.receive(packet);
////////
////////                // copy immediately so buf can be reused
////////                byte[]      data       = Arrays.copyOf(packet.getData(), packet.getLength());
////////                InetAddress sender     = packet.getAddress();
////////                int         senderPort = packet.getPort();
////////
////////                // dispatch to virtual thread — receive loop never blocks
////////                Thread.ofVirtual().start(() -> handlePacket(data, sender, senderPort));
////////
////////            } catch (SocketException e) {
////////                if (running) e.printStackTrace();
////////                break;
////////            } catch (Exception ignored) {}
////////        }
////////    }
//////
////////    private void receiveLoop() {
////////        byte[] buf = new byte[16000];
////////        while (running) {
////////            try {
////////                DatagramPacket packet = new DatagramPacket(buf, buf.length);
////////                recvSocket.receive(packet);
////////
////////                byte[] data       = Arrays.copyOf(packet.getData(), packet.getLength());
////////                InetAddress sender = packet.getAddress();
////////                int senderPort     = packet.getPort();
////////
////////                if (data.length > 0 && data[0] == MSG_REPLICA_ACK) {
////////                    // ACK — handle inline, don't spawn thread
////////                    // just a map lookup and countDown, very fast
////////                    try {
////////                        DataInputStream in = new DataInputStream(
////////                                new ByteArrayInputStream(data));
////////                        in.readByte(); // consume msgType
////////                        long repId = in.readLong();
////////                        AtomicInteger successes = pendingSuccesses.get(repId);
////////                        CountDownLatch latch    = pendingLatches.get(repId);
////////                        if (successes != null && latch != null) {
////////                            successes.incrementAndGet();
////////                            latch.countDown();
////////                        }
////////                    } catch (Exception ignored) {}
////////
////////                } else {
////////                    // replica write — needs more work, dispatch to virtual thread
////////                    Thread.ofVirtual().start(() -> handlePacket(data, sender, senderPort));
////////                }
////////
////////            } catch (SocketException e) {
////////                if (running) e.printStackTrace();
////////                break;
////////            } catch (Exception ignored) {}
////////        }
////////    }
//////    // ── Packet handler ────────────────────────────────────────────────────────
////////    private void handlePacket(byte[] data, InetAddress sender, int senderPort) {
//////////        System.err.println("[ReplicaManager] Got packet from " + sender + ":" + senderPort
//////////                + " type=0x" + String.format("%02X", data[0]));
////////        try {
////////
////////            DataInputStream in = new DataInputStream(new ByteArrayInputStream(data));
////////            byte msgType = in.readByte();
////////
////////            if (msgType == MSG_REPLICA_ACK) {
////////                // ── Primary side: backup is ACKing our write ──────────────
////////                long           repId     = in.readLong();
////////                AtomicInteger  successes = pendingSuccesses.get(repId);
////////                CountDownLatch latch     = pendingLatches.get(repId);
////////                if (successes != null && latch != null) {
////////                    successes.incrementAndGet();
////////                    latch.countDown();
////////                }
////////
////////            } else if (msgType == MSG_REPLICA_WRITE) {
////////                // ── Backup side: primary wants us to store a write ────────
////////                long   repId       = in.readLong();
////////                int    primaryPort = in.readInt();
////////                byte   command     = in.readByte();
////////                int    keyLen      = in.readInt();
////////                byte[] key         = new byte[keyLen];
////////                in.readFully(key);
////////
////////                if (command == 0x01) {
////////                    int    valLen = in.readInt();
////////                    byte[] val    = new byte[valLen];
////////                    in.readFully(val);
////////                    store.replicaPut(ByteString.copyFrom(key), val);
////////                } else if (command == 0x03) {
////////                    store.replicaDelete(ByteString.copyFrom(key));
////////                }
////////
////////                // send ACK back to primary's replica port
////////                ByteArrayOutputStream baos = new ByteArrayOutputStream(9);
////////                DataOutputStream      out  = new DataOutputStream(baos);
////////                out.writeByte(MSG_REPLICA_ACK);
////////                out.writeLong(repId);
////////                byte[] ack = baos.toByteArray();
////////
////////                DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
////////                s.send(new DatagramPacket(ack, ack.length, sender, primaryPort));
////////            }
////////
////////        } catch (Exception e) {
////////            System.err.println("[ReplicaManager] handlePacket error: " + e.getMessage());
////////        }
////////    }
//////
//////    // ── Replication ───────────────────────────────────────────────────────────
//////
//////    /**
//////     * Send a write to all backups and wait for quorum (2 out of 3 ACKs).
//////     * Retries up to MAX_ATTEMPTS times if packets are lost.
//////     * Returns true if quorum was met, false if it timed out.
//////     */
////////    public boolean replicateAndWait(byte command, byte[] key, byte[] storedValue,
////////                                    List<String> backups) {
////////        if (backups.isEmpty()) return true;
////////
////////        long repId  = repIdGen.incrementAndGet();
////////        int  needed = Math.min(2, backups.size());
////////        CountDownLatch latch     = new CountDownLatch(needed);
////////        AtomicInteger  successes = new AtomicInteger(0);
////////
////////        pendingLatches.put(repId, latch);
////////        pendingSuccesses.put(repId, successes);
////////
////////        try {
////////            // build packet once — same packet reused across all retries
////////            byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
////////            if (packet == null) return false; // serialization failed
////////
////////            int perAttemptMs = REPLICATION_TIMEOUT_MS / MAX_ATTEMPTS; // ~66ms each
////////
////////            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
////////                // already have quorum — stop early
////////                if (successes.get() >= needed) break;
////////
////////                // send to all backups — we don't track per-backup ACKs
////////                // so we just resend to everyone, idempotent on backup side
////////                sendToAll(packet, backups);
////////
////////                // wait for this attempt's slice of the timeout
////////                try {
////////                    if (latch.await(perAttemptMs, TimeUnit.MILLISECONDS)) {
////////                        break; // quorum met — stop retrying
////////                    }
////////                } catch (InterruptedException e) {
////////                    Thread.currentThread().interrupt();
////////                    return false;
////////                }
////////
////////
////////
////////                if (attempt < MAX_ATTEMPTS - 1) {
////////                    System.err.println("[ReplicaManager] Retry " + (attempt + 1) +
////////                            " for repId=" + repId +
////////                            " (successes so far: " + successes.get() + ")");
////////                }
////////            }
////////
////////            return successes.get() >= needed;
////////
////////        } finally {
////////            pendingLatches.remove(repId);
////////            pendingSuccesses.remove(repId);
////////        }
////////    }
//////    public boolean replicateAndWait(byte command, byte[] key, byte[] storedValue,
//////                                    List<String> backups) {
//////        if (backups.isEmpty()) return true;
//////
//////        long repId  = repIdGen.incrementAndGet();
//////        int  needed = Math.min(2, backups.size());
//////        CountDownLatch latch     = new CountDownLatch(needed);
//////        AtomicInteger  successes = new AtomicInteger(0);
//////
//////        pendingLatches.put(repId, latch);
//////        pendingSuccesses.put(repId, successes);
//////
//////        try {
//////            byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
//////            if (packet == null) return false;
//////
//////            int perAttemptMs = REPLICATION_TIMEOUT_MS / MAX_ATTEMPTS;
//////
//////            for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
//////                if (successes.get() >= needed) break;
//////
//////                sendToAll(packet, backups);
//////
//////                try {
//////                    long start = System.nanoTime();  // ← ADD
//////                    if (latch.await(perAttemptMs, TimeUnit.MILLISECONDS)) {
//////                        long ms = (System.nanoTime() - start) / 1_000_000;  // ← ADD
//////                        System.err.println("[Replica] quorum in " + ms + "ms attempt=" + attempt + " successes=" + successes.get() + "/" + needed);  // ← ADD
//////                        break;
//////                    } else {
//////                        long ms = (System.nanoTime() - start) / 1_000_000;  // ← ADD
//////                        System.err.println("[Replica] timeout after " + ms + "ms attempt=" + attempt + " successes=" + successes.get() + "/" + needed);  // ← ADD
//////                    }
//////                } catch (InterruptedException e) {
//////                    Thread.currentThread().interrupt();
//////                    return false;
//////                }
//////
//////                if (attempt < MAX_ATTEMPTS - 1) {
//////                    System.err.println("[ReplicaManager] Retry " + (attempt + 1) +
//////                            " for repId=" + repId +
//////                            " (successes so far: " + successes.get() + ")");
//////                }
//////            }
//////
//////            return successes.get() >= needed;
//////
//////        } finally {
//////            pendingLatches.remove(repId);
//////            pendingSuccesses.remove(repId);
//////        }
//////    }
//////
//////    // ── Helpers ───────────────────────────────────────────────────────────────
//////
//////    private byte[] buildReplicaPacket(long repId, byte command,
//////                                      byte[] key, byte[] storedValue) {
//////        try {
//////            ByteArrayOutputStream baos = new ByteArrayOutputStream();
//////            DataOutputStream      buf  = new DataOutputStream(baos);
//////            buf.writeByte(MSG_REPLICA_WRITE);
//////            buf.writeLong(repId);
//////            buf.writeInt(port + REPLICA_PORT_OFFSET); // ACK return port
//////            buf.writeByte(command);
//////            buf.writeInt(key.length);
//////            buf.write(key);
//////            if (command == 0x01 && storedValue != null) {
//////                buf.writeInt(storedValue.length);
//////                buf.write(storedValue);
//////            }
//////            buf.flush();
//////            return baos.toByteArray();
//////        } catch (IOException e) {
//////            System.err.println("[ReplicaManager] Failed to build packet: " + e.getMessage());
//////            return null;
//////        }
//////    }
//////
//////    private void sendToAll(byte[] packet, List<String> backups) {
//////        for (String backup : backups) {
//////            Thread.ofVirtual().start(() -> {
//////                try {
//////                    String[]    parts      = backup.split(":");
//////                    InetAddress addr       = InetAddress.getByName(parts[0]);
//////                    int         backupPort = Integer.parseInt(parts[1]) + REPLICA_PORT_OFFSET;
//////                    DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
//////                    s.send(new DatagramPacket(packet, packet.length, addr, backupPort));
//////                } catch (Exception e) {
//////                    System.err.println("[ReplicaManager] Send failed to " + backup);
//////                }
//////            });
//////        }
//////    }
//////
//////    private void sendAck(long repId, InetAddress sender, int primaryPort) {
//////        try {
//////            byte[] ack = ackBuf.get(); // no allocation
//////            ack[0] = MSG_REPLICA_ACK;
//////            ack[1] = (byte)(repId >> 56);
//////            ack[2] = (byte)(repId >> 48);
//////            ack[3] = (byte)(repId >> 40);
//////            ack[4] = (byte)(repId >> 32);
//////            ack[5] = (byte)(repId >> 24);
//////            ack[6] = (byte)(repId >> 16);
//////            ack[7] = (byte)(repId >>  8);
//////            ack[8] = (byte)(repId);
//////            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
//////            s.send(new DatagramPacket(ack, ack.length, sender, primaryPort));
//////        } catch (Exception ignored) {}
//////    }
//////}
////
////package com.g23.CPEN431.A11;
////
////import com.google.protobuf.ByteString;
////
////import java.io.*;
////import java.net.*;
////import java.nio.channels.DatagramChannel;
////import java.util.*;
////import java.util.concurrent.*;
////import java.util.concurrent.atomic.AtomicInteger;
////import java.util.concurrent.atomic.AtomicLong;
////import java.util.function.Consumer;
////
/////**
//// * Event-driven UDP replication for RF=4.
//// *
//// * Key design: NO BLOCKING. The request thread never waits for ACKs.
//// * Instead:
//// *  1. Primary sends replica packets to all backups
//// *  2. Primary registers a ReplicationState with a callback
//// *  3. Request thread returns immediately
//// *  4. ACKs arrive → receive thread calls state.ack() inline
//// *  5. When quorum is met → callback fires → response sent to client
//// *  6. Scheduler fires timeout → retry or callback(false) → error to client
//// *
//// * Zero virtual threads are ever parked. Carrier threads always free.
//// *
//// * AI was used in implementation
//// */
////public class ReplicaManager {
////
////    public  static final int  REPLICA_PORT_OFFSET    = 4000;
////    private static final byte MSG_REPLICA_WRITE      = (byte) 0xFE;
////    private static final byte MSG_REPLICA_ACK        = (byte) 0xFF;
////    private static final int  REPLICATION_TIMEOUT_MS = 200;
////    private static final int  MAX_ATTEMPTS           = 2;
////    private static final int  NUM_RECEIVERS          = 8;
////    private static final int  SOCKET_BUF_SIZE        = 4 * 1024 * 1024;
////
////    // ── ReplicationState ──────────────────────────────────────────────────────
////    private class ReplicationState {
////        final long              repId;
////        final int               needed;
////        final byte[]            packet;
////        final List<String>      backups;
////        final AtomicInteger     successes = new AtomicInteger(0);
////        final AtomicInteger     attempts  = new AtomicInteger(0);
////        final Consumer<Boolean> onComplete;
////        volatile ScheduledFuture<?> timeoutTask;
////
////        ReplicationState(long repId, int needed, byte[] packet,
////                         List<String> backups, Consumer<Boolean> onComplete) {
////            this.repId      = repId;
////            this.needed     = needed;
////            this.packet     = packet;
////            this.backups    = backups;
////            this.onComplete = onComplete;
////        }
////
////        void ack() {
////            if (successes.incrementAndGet() == needed) {
////                ScheduledFuture<?> t = timeoutTask;
////                if (t != null) t.cancel(false);
////                pendingReplications.remove(repId);
////                Thread.ofVirtual().start(() -> onComplete.accept(true));
////            }
////        }
////        void timeout() {
////            if (successes.get() >= needed) return;
////            int attempt = attempts.incrementAndGet();
////            if (attempt < MAX_ATTEMPTS) {
////                sendToAll(packet, backups);
////                timeoutTask = scheduler.schedule(this::timeout,
////                        REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
////            } else {
////                pendingReplications.remove(repId);
////                Thread.ofVirtual().start(() -> onComplete.accept(false));
////            }
////        }
////    }
////
////    // ── Fields ────────────────────────────────────────────────────────────────
////    private final int     port;
////    private final KVStore store;
////
////    private final ConcurrentHashMap<Long, ReplicationState> pendingReplications
////            = new ConcurrentHashMap<>();
////    private final AtomicLong repIdGen = new AtomicLong(0);
////
////    private final ConcurrentHashMap<String, DatagramSocket> backupSockets
////            = new ConcurrentHashMap<>();
////
////    private final DatagramSocket[] ackSendSockets = new DatagramSocket[2];
////    private final AtomicInteger    ackRobin       = new AtomicInteger(0);
////
////    private final ThreadLocal<byte[]> ackBuf = ThreadLocal.withInitial(() -> new byte[9]);
////
////    private final ScheduledExecutorService scheduler =
////            Executors.newScheduledThreadPool(2);
////    private final ExecutorService receiverExecutor =
////            Executors.newFixedThreadPool(NUM_RECEIVERS);
////
////    private volatile boolean running = false;
////
////    // ── Constructor ───────────────────────────────────────────────────────────
////    public ReplicaManager(int port, KVStore store) throws IOException {
////        this.port  = port;
////        this.store = store;
////        for (int i = 0; i < 2; i++) {
////            ackSendSockets[i] = new DatagramSocket();
////            ackSendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
////        }
////    }
////
////    // ── Lifecycle ─────────────────────────────────────────────────────────────
////    public void start() {
////        running = true;
////        for (int i = 0; i < NUM_RECEIVERS; i++) {
////            receiverExecutor.submit(this::receiveLoop);
////        }
////        System.err.println("[ReplicaManager] Listening on port " + (port + REPLICA_PORT_OFFSET));
////    }
////
////    public void stop() {
////        running = false;
////        receiverExecutor.shutdownNow();
////        scheduler.shutdownNow();
////        backupSockets.values().forEach(DatagramSocket::close);
////        backupSockets.clear();
////        for (DatagramSocket s : ackSendSockets) if (s != null) s.close();
////    }
////
////    // ── Receive loop (platform threads) ──────────────────────────────────────
////    private void receiveLoop() {
////        try {
////            DatagramChannel channel = DatagramChannel.open();
////            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
////            channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
////            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
////            DatagramSocket recvSocket = channel.socket();
////
////            byte[]         buf    = new byte[16384];
////            DatagramPacket packet = new DatagramPacket(buf, buf.length);
////
////            while (running) {
////                try {
////                    recvSocket.receive(packet);
////                    int len = packet.getLength();
////                    if (len < 1) continue;
////
////                    byte msgType = buf[0];
////
////                    if (msgType == MSG_REPLICA_ACK) {
////                        // inline — instant, zero allocation
////                        if (len < 9) continue;
////                        long repId = readLong(buf, 1);
////                        ReplicationState state = pendingReplications.get(repId);
////                        if (state != null) state.ack();
////
////                    } else if (msgType == MSG_REPLICA_WRITE) {
////                        // dispatch to virtual thread so receive loop never blocks
////                        byte[]      data   = new byte[len];
////                        System.arraycopy(buf, 0, data, 0, len);
////                        InetAddress sender = packet.getAddress();
////                        Thread.ofVirtual().start(() -> handleWriteInline(data, len, sender));
////                    }
////
////                } catch (Exception ignored) {}
////            }
////        } catch (Exception e) {
////            if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
////        }
////    }
////
////    private void handleWriteInline(byte[] buf, int len, InetAddress sender) {
////        try {
////            if (len < 18) return;
////            long repId       = readLong(buf, 1);
////            int  primaryPort = readInt(buf, 9);
////            byte command     = buf[13];
////            int  keyLen      = readInt(buf, 14);
////            if (len < 18 + keyLen) return;
////
////            ByteString key    = ByteString.copyFrom(buf, 18, keyLen);
////            int        offset = 18 + keyLen;
////
////            if (command == 0x01) {
////                if (len < offset + 4) return;
////                int valLen = readInt(buf, offset); offset += 4;
////                if (len < offset + valLen) return;
////                byte[] val = new byte[valLen];
////                System.arraycopy(buf, offset, val, 0, valLen);
////                store.replicaPut(key, val);
////            } else if (command == 0x03) {
////                store.replicaDelete(key);
////            }
////
////            sendAck(repId, sender, primaryPort);
////        } catch (Exception e) {
////            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
////        }
////    }
////
////    private void sendAck(long repId, InetAddress sender, int primaryPort) {
////        try {
////            byte[] ack = ackBuf.get();
////            ack[0] = MSG_REPLICA_ACK;
////            writeLong(ack, 1, repId);
////            DatagramSocket s = ackSendSockets[ackRobin.getAndIncrement() % 2];
////            s.send(new DatagramPacket(ack, ack.length, sender, primaryPort));
////        } catch (Exception ignored) {}
////    }
////
////    // ── Event-driven replication (primary side) ───────────────────────────────
////    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
////                               List<String> backups, Consumer<Boolean> onComplete) {
////        if (backups.isEmpty()) {
////            onComplete.accept(true);
////            return;
////        }
////
////        long repId  = repIdGen.incrementAndGet();
////        int  needed = Math.min(2, backups.size());
////
////        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
////        if (packet == null) {
////            onComplete.accept(false);
////            return;
////        }
////
////        ReplicationState state = new ReplicationState(repId, needed, packet, backups, onComplete);
////        pendingReplications.put(repId, state);
////
////        sendToAll(packet, backups);
////
////        state.timeoutTask = scheduler.schedule(
////                state::timeout, REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
////    }
////
////    // ── Helpers ───────────────────────────────────────────────────────────────
////    private byte[] buildReplicaPacket(long repId, byte command,
////                                      byte[] key, byte[] storedValue) {
////        try {
////            int size = 1 + 8 + 4 + 1 + 4 + key.length
////                    + (command == 0x01 && storedValue != null ? 4 + storedValue.length : 0);
////            ByteArrayOutputStream baos = new ByteArrayOutputStream(size);
////            DataOutputStream      buf  = new DataOutputStream(baos);
////            buf.writeByte(MSG_REPLICA_WRITE);
////            buf.writeLong(repId);
////            buf.writeInt(port + REPLICA_PORT_OFFSET);
////            buf.writeByte(command);
////            buf.writeInt(key.length);
////            buf.write(key);
////            if (command == 0x01 && storedValue != null) {
////                buf.writeInt(storedValue.length);
////                buf.write(storedValue);
////            }
////            buf.flush();
////            return baos.toByteArray();
////        } catch (IOException e) {
////            System.err.println("[ReplicaManager] Build packet error: " + e.getMessage());
////            return null;
////        }
////    }
////
////    private void sendToAll(byte[] packet, List<String> backups) {
////        for (String backup : backups) {
////            try {
////                String[]    parts      = backup.split(":");
////                InetAddress addr       = InetAddress.getByName(parts[0]);
////                int         backupPort = Integer.parseInt(parts[1]) + REPLICA_PORT_OFFSET;
////                getBackupSocket(backup).send(
////                        new DatagramPacket(packet, packet.length, addr, backupPort));
////            } catch (Exception e) {
////                System.err.println("[ReplicaManager] Send failed to " + backup);
////            }
////        }
////    }
////
////    private DatagramSocket getBackupSocket(String backup) {
////        return backupSockets.computeIfAbsent(backup, addr -> {
////            try {
////                DatagramSocket s = new DatagramSocket();
////                s.setSendBufferSize(SOCKET_BUF_SIZE);
////                return s;
////            } catch (SocketException e) { throw new RuntimeException(e); }
////        });
////    }
////
////    private static long readLong(byte[] b, int i) {
////        return (((long)b[i]&0xff)<<56)|(((long)b[i+1]&0xff)<<48)|
////                (((long)b[i+2]&0xff)<<40)|(((long)b[i+3]&0xff)<<32)|
////                (((long)b[i+4]&0xff)<<24)|(((long)b[i+5]&0xff)<<16)|
////                (((long)b[i+6]&0xff)<<8)|(((long)b[i+7]&0xff));
////    }
////
////    private static int readInt(byte[] b, int i) {
////        return (((int)b[i]&0xff)<<24)|(((int)b[i+1]&0xff)<<16)|
////                (((int)b[i+2]&0xff)<<8)|(((int)b[i+3]&0xff));
////    }
////
////    private static void writeLong(byte[] b, int i, long v) {
////        b[i]=(byte)(v>>56);b[i+1]=(byte)(v>>48);b[i+2]=(byte)(v>>40);b[i+3]=(byte)(v>>32);
////        b[i+4]=(byte)(v>>24);b[i+5]=(byte)(v>>16);b[i+6]=(byte)(v>>8);b[i+7]=(byte)v;
////    }
////}
//
////package com.g23.CPEN431.A11;
////
////import com.google.protobuf.ByteString;
////
////import java.io.*;
////import java.net.*;
////import java.nio.channels.DatagramChannel;
////import java.util.*;
////import java.util.concurrent.*;
////import java.util.concurrent.atomic.AtomicInteger;
////import java.util.concurrent.atomic.AtomicLong;
////import java.util.function.Consumer;
////
/////**
//// * Event-driven UDP replication for RF=4.
//// *
//// * Key design: NO BLOCKING. The request thread never waits for ACKs.
//// *  1. Primary sends replica packets to all backups
//// *  2. Primary registers a ReplicationState with a callback
//// *  3. Request thread returns immediately
//// *  4. ACKs arrive → receive thread calls state.ack() inline
//// *  5. When quorum is met → callback fires on virtual thread → response sent to client
//// *  6. Scheduler fires timeout → retry or callback(false) → error to client
//// *
//// * AI was used in implementation
//// */
////public class ReplicaManager {
////
////    public  static final int  REPLICA_PORT_OFFSET    = 4000;
////    private static final byte MSG_REPLICA_WRITE      = (byte) 0xFE;
////    private static final byte MSG_REPLICA_ACK        = (byte) 0xFF;
////    private static final int  REPLICATION_TIMEOUT_MS = 200;
////    private static final int  MAX_ATTEMPTS           = 2;
////    private static final int  NUM_RECEIVERS          = 4;
////    private static final int  NUM_SEND_SOCKETS       = 4;
////    private static final int  SOCKET_BUF_SIZE        = 8 * 1024 * 1024;
////
////    // ── Cached backup address ─────────────────────────────────────────────────
////    private record BackupAddr(InetAddress addr, int port) {}
////
////    // ── ReplicationState ──────────────────────────────────────────────────────
////    private class ReplicationState {
////        final long              repId;
////        final int               needed;
////        final byte[]            packet;
////        final List<String>      backups;
////        final AtomicInteger     successes = new AtomicInteger(0);
////        final AtomicInteger     attempts  = new AtomicInteger(0);
////        final Consumer<Boolean> onComplete;
////        volatile ScheduledFuture<?> timeoutTask;
////
////        ReplicationState(long repId, int needed, byte[] packet,
////                         List<String> backups, Consumer<Boolean> onComplete) {
////            this.repId      = repId;
////            this.needed     = needed;
////            this.packet     = packet;
////            this.backups    = backups;
////            this.onComplete = onComplete;
////        }
////
////        void ack() {
////            if (successes.incrementAndGet() == needed) {
////                ScheduledFuture<?> t = timeoutTask;
////                if (t != null) t.cancel(false);
////                pendingReplications.remove(repId);
////                Thread.ofVirtual().start(() -> onComplete.accept(true));
////            }
////        }
////
////        void timeout() {
////            if (successes.get() >= needed) return;
////            int attempt = attempts.incrementAndGet();
////            if (attempt < MAX_ATTEMPTS) {
////                sendToAll(packet, backups);
////                timeoutTask = scheduler.schedule(this::timeout,
////                        REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
////            } else {
////                pendingReplications.remove(repId);
////                Thread.ofVirtual().start(() -> onComplete.accept(false));
////            }
////        }
////    }
////
////    // ── Fields ────────────────────────────────────────────────────────────────
////    private final int     port;
////    private final KVStore store;
////
////    private final ConcurrentHashMap<Long, ReplicationState> pendingReplications
////            = new ConcurrentHashMap<>();
////    private final AtomicLong repIdGen = new AtomicLong(0);
////
////    // Send socket pool — round-robin across all sends (replication + ACKs)
////    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
////    private final AtomicInteger    sendRobin   = new AtomicInteger(0);
////
////    // DNS cache — resolve each backup once
////    private final ConcurrentHashMap<String, BackupAddr> resolvedBackups
////            = new ConcurrentHashMap<>();
////
////    private final ThreadLocal<byte[]> ackBuf = ThreadLocal.withInitial(() -> new byte[9]);
////
////    private final ScheduledExecutorService scheduler =
////            Executors.newScheduledThreadPool(2);
////    private final ExecutorService receiverExecutor =
////            Executors.newFixedThreadPool(NUM_RECEIVERS);
////
////    private volatile boolean running = false;
////
////    // ── Constructor ───────────────────────────────────────────────────────────
////    public ReplicaManager(int port, KVStore store) throws IOException {
////        this.port  = port;
////        this.store = store;
////        for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
////            sendSockets[i] = new DatagramSocket();
////            sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
////        }
////    }
////
////    // ── Lifecycle ─────────────────────────────────────────────────────────────
////    public void start() {
////        running = true;
////        for (int i = 0; i < NUM_RECEIVERS; i++) {
////            receiverExecutor.submit(this::receiveLoop);
////        }
////        System.err.println("[ReplicaManager] Listening on port " + (port + REPLICA_PORT_OFFSET));
////    }
////
////    public void stop() {
////        running = false;
////        receiverExecutor.shutdownNow();
////        scheduler.shutdownNow();
////        for (DatagramSocket s : sendSockets) if (s != null) s.close();
////    }
////
////    // ── Receive loop (platform threads) ──────────────────────────────────────
////    private void receiveLoop() {
////        try {
////            DatagramChannel channel = DatagramChannel.open();
////            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
////            channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
////            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
////            DatagramSocket recvSocket = channel.socket();
////
////            byte[]         buf    = new byte[16384];
////            DatagramPacket packet = new DatagramPacket(buf, buf.length);
////
////            while (running) {
////                try {
////                    recvSocket.receive(packet);
////                    int len = packet.getLength();
////                    if (len < 1) continue;
////
////                    byte msgType = buf[0];
////
////                    if (msgType == MSG_REPLICA_ACK) {
////                        if (len < 9) continue;
////                        long repId = readLong(buf, 1);
////                        ReplicationState state = pendingReplications.get(repId);
////                        if (state != null) state.ack();
////
////                    } else if (msgType == MSG_REPLICA_WRITE) {
////                        byte[]      data   = new byte[len];
////                        System.arraycopy(buf, 0, data, 0, len);
////                        InetAddress sender = packet.getAddress();
////                        Thread.ofVirtual().start(() -> handleWrite(data, len, sender));
////                    }
////
////                } catch (Exception ignored) {}
////            }
////        } catch (Exception e) {
////            if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
////        }
////    }
////
////    // ── Backup side: apply write and ACK ─────────────────────────────────────
////    private final AtomicLong backupWriteCount = new AtomicLong(0);
////    private final AtomicLong backupWriteNanos = new AtomicLong(0);
////    private void handleWrite(byte[] buf, int len, InetAddress sender) {
////        try {
////            long t0 = System.nanoTime();
////            if (len < 18) return;
////            long repId       = readLong(buf, 1);
////            int  primaryPort = readInt(buf, 9);
////            byte command     = buf[13];
////            int  keyLen      = readInt(buf, 14);
////            if (len < 18 + keyLen) return;
////
////            ByteString key    = ByteString.copyFrom(buf, 18, keyLen);
////            int        offset = 18 + keyLen;
////
////            if (command == 0x01) {
////                if (len < offset + 4) return;
////                int valLen = readInt(buf, offset); offset += 4;
////                if (len < offset + valLen) return;
////                byte[] val = new byte[valLen];
////                System.arraycopy(buf, offset, val, 0, valLen);
////                store.replicaPut(key, val);
////            } else if (command == 0x03) {
////                store.replicaDelete(key);
////            }
////
////            sendAck(repId, sender, primaryPort);
////            long t1 = System.nanoTime();
////            long count = backupWriteCount.incrementAndGet();
////            backupWriteNanos.addAndGet(t1 - t0);
////            if (count % 5000 == 0) {
////                System.err.println("[BackupWrite] avg=" + (backupWriteNanos.get() / count / 1000)
////                        + "us count=" + count);
////            }
////        } catch (Exception e) {
////            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
////        }
////    }
////
////    private void sendAck(long repId, InetAddress sender, int primaryPort) {
////        try {
////            byte[] ack = ackBuf.get();
////            ack[0] = MSG_REPLICA_ACK;
////            writeLong(ack, 1, repId);
////            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
////            s.send(new DatagramPacket(ack, ack.length, sender, primaryPort));
////        } catch (Exception ignored) {}
////    }
////
////    // ── Primary side: event-driven replication ───────────────────────────────
//////    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
//////                               List<String> backups, Consumer<Boolean> onComplete) {
//////        if (backups.isEmpty()) {
//////            onComplete.accept(true);
//////            return;
//////        }
//////
//////        long repId  = repIdGen.incrementAndGet();
//////        int  needed = Math.min(2, backups.size());
//////
//////        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
//////        if (packet == null) {
//////            onComplete.accept(false);
//////            return;
//////        }
//////
//////        ReplicationState state = new ReplicationState(repId, needed, packet, backups, onComplete);
//////        pendingReplications.put(repId, state);
//////
//////        sendToAll(packet, backups);
//////
//////        state.timeoutTask = scheduler.schedule(
//////                state::timeout, REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
//////    }
////    // Add these fields to ReplicaManager:
////    private final AtomicLong totalSendNanos   = new AtomicLong(0);
////    private final AtomicLong totalBuildNanos  = new AtomicLong(0);
////    private final AtomicLong totalReplicaCalls = new AtomicLong(0);
////    private final AtomicLong quorumSuccesses  = new AtomicLong(0);
////    private final AtomicLong quorumTimeouts   = new AtomicLong(0);
////
////    // Then in replicateAsync, wrap the key operations:
////    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
////                               List<String> backups, Consumer<Boolean> onComplete) {
////        if (backups.isEmpty()) {
////            onComplete.accept(true);
////            return;
////        }
////
////        long count = totalReplicaCalls.incrementAndGet();
////        long repId = repIdGen.incrementAndGet();
////        int  needed = Math.min(2, backups.size());
////
////        long t0 = System.nanoTime();
////        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
////        long t1 = System.nanoTime();
////        totalBuildNanos.addAndGet(t1 - t0);
////
////        if (packet == null) { onComplete.accept(false); return; }
////
////        // Wrap callback to track success/failure
////        Consumer<Boolean> tracked = (success) -> {
////            if (success) quorumSuccesses.incrementAndGet();
////            else         quorumTimeouts.incrementAndGet();
////            onComplete.accept(success);
////        };
////
////        ReplicationState state = new ReplicationState(
////                repId, needed, packet, backups, tracked);
////        pendingReplications.put(repId, state);
////
////        long t2 = System.nanoTime();
////        sendToAll(packet, backups);
////        long t3 = System.nanoTime();
////        totalSendNanos.addAndGet(t3 - t2);
////
////        state.timeoutTask = scheduler.schedule(
////                state::timeout, REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
////
////        // Print stats every 10000 calls
////        if (count % 10000 == 0) {
////            System.err.println("[ReplicaStats] calls=" + count
////                    + " avgBuild=" + (totalBuildNanos.get() / count / 1000) + "us"
////                    + " avgSend=" + (totalSendNanos.get() / count / 1000) + "us"
////                    + " quorumOK=" + quorumSuccesses.get()
////                    + " quorumFail=" + quorumTimeouts.get()
////                    + " pending=" + pendingReplications.size());
////        }
////    }
////
////    // ── Helpers ───────────────────────────────────────────────────────────────
////    private byte[] buildReplicaPacket(long repId, byte command,
////                                      byte[] key, byte[] storedValue) {
////        try {
////            int size = 1 + 8 + 4 + 1 + 4 + key.length
////                    + (command == 0x01 && storedValue != null ? 4 + storedValue.length : 0);
////            byte[] buf = new byte[size];
////            int i = 0;
////            buf[i++] = MSG_REPLICA_WRITE;
////            writeLong(buf, i, repId);           i += 8;
////            writeInt(buf, i, port + REPLICA_PORT_OFFSET); i += 4;
////            buf[i++] = command;
////            writeInt(buf, i, key.length);       i += 4;
////            System.arraycopy(key, 0, buf, i, key.length); i += key.length;
////            if (command == 0x01 && storedValue != null) {
////                writeInt(buf, i, storedValue.length); i += 4;
////                System.arraycopy(storedValue, 0, buf, i, storedValue.length);
////            }
////            return buf;
////        } catch (Exception e) {
////            System.err.println("[ReplicaManager] Build packet error: " + e.getMessage());
////            return null;
////        }
////    }
////
////    private BackupAddr resolveBackup(String backup) {
////        return resolvedBackups.computeIfAbsent(backup, b -> {
////            try {
////                String[] parts = b.split(":");
////                return new BackupAddr(
////                        InetAddress.getByName(parts[0]),
////                        Integer.parseInt(parts[1]) + REPLICA_PORT_OFFSET);
////            } catch (Exception e) { throw new RuntimeException(e); }
////        });
////    }
////
////    private void sendToAll(byte[] packet, List<String> backups) {
////        for (String backup : backups) {
////            try {
////                BackupAddr dst = resolveBackup(backup);
////                DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
////                s.send(new DatagramPacket(packet, packet.length, dst.addr, dst.port));
////            } catch (Exception e) {
////                System.err.println("[ReplicaManager] Send failed to " + backup);
////            }
////        }
////    }
////
////
////
////    // ── Wire helpers ─────────────────────────────────────────────────────────
////    private static long readLong(byte[] b, int i) {
////        return (((long)b[i]&0xff)<<56)|(((long)b[i+1]&0xff)<<48)|
////                (((long)b[i+2]&0xff)<<40)|(((long)b[i+3]&0xff)<<32)|
////                (((long)b[i+4]&0xff)<<24)|(((long)b[i+5]&0xff)<<16)|
////                (((long)b[i+6]&0xff)<<8)|(((long)b[i+7]&0xff));
////    }
////
////    private static int readInt(byte[] b, int i) {
////        return (((int)b[i]&0xff)<<24)|(((int)b[i+1]&0xff)<<16)|
////                (((int)b[i+2]&0xff)<<8)|(((int)b[i+3]&0xff));
////    }
////
////    private static void writeLong(byte[] b, int i, long v) {
////        b[i]=(byte)(v>>56);b[i+1]=(byte)(v>>48);b[i+2]=(byte)(v>>40);b[i+3]=(byte)(v>>32);
////        b[i+4]=(byte)(v>>24);b[i+5]=(byte)(v>>16);b[i+6]=(byte)(v>>8);b[i+7]=(byte)v;
////    }
////
////    private static void writeInt(byte[] b, int i, int v) {
////        b[i]=(byte)(v>>24);b[i+1]=(byte)(v>>16);b[i+2]=(byte)(v>>8);b[i+3]=(byte)v;
////    }
////
//
//package com.g23.CPEN431.A11;
//
//import com.google.protobuf.ByteString;
//
//import java.io.*;
//import java.net.*;
//import java.nio.channels.DatagramChannel;
//import java.util.*;
//import java.util.concurrent.*;
//import java.util.concurrent.atomic.AtomicInteger;
//import java.util.concurrent.atomic.AtomicLong;
//import java.util.function.Consumer;
//
///**
// * Event-driven UDP replication for RF=4.
// *
// * Design:
// *  - Primary sends replica packets to all backups, returns immediately
// *  - ACKs arrive -> receiver thread fires callback when quorum met
// *  - Targeted retries: only resend to backups that haven't ACKed
// *  - Exponential backoff: 30ms, 60ms, 120ms
// *  - Double ACK: backup sends ACK twice (9 bytes each, negligible)
// *  - Inline backup writes: no virtual thread spawn on backup side
// *  - 13-byte ACK format includes backup port for identity tracking
// *
// * Wire format (primary -> backup):
// *  byte    MSG_REPLICA_WRITE (0xFE)
// *  long    replicationId
// *  int     primaryAckPort  (port + 4000)
// *  byte    command         (0x01=PUT, 0x03=DELETE)
// *  int     keyLen
// *  bytes   key
// *  int     valLen          (PUT only)
// *  bytes   val             (PUT only)
// *
// * Wire format (backup -> primary):
// *  byte    MSG_REPLICA_ACK (0xFF)
// *  long    replicationId
// *  int     backupPort      (backup's base port, used as identity)
// *
// * AI was used in implementation
// */
//public class ReplicaManager {
//
//    // ── Constants ─────────────────────────────────────────────────────────────
//    public  static final int  REPLICA_PORT_OFFSET = 4000;
//    private static final byte MSG_REPLICA_WRITE   = (byte) 0xFE;
//    private static final byte MSG_REPLICA_ACK     = (byte) 0xFF;
//
//    private static final int  BASE_RETRY_MS       = 30;   // first retry at 30ms
//    private static final int  MAX_ATTEMPTS        = 4;    // 30, 60, 120, fail = 210ms total
//    private static final int  NUM_RECEIVERS       = 8;
//    private static final int  NUM_SEND_SOCKETS    = 8;
////    private static final int  SOCKET_BUF_SIZE     = 8 * 1024 * 1024;
//
//    private static final int  ACK_SIZE            = 13;   // 1 + 8 + 4
//
//    // ── ReplicationState ──────────────────────────────────────────────────────
//    private class ReplicationState {
//        final long              repId;
//        final int               needed;
//        final byte[]            packet;
//        final List<String>      backups;
//        final AtomicInteger     successes = new AtomicInteger(0);
//        final AtomicInteger     attempts  = new AtomicInteger(0);
//        final Consumer<Boolean> onComplete;
//        volatile ScheduledFuture<?> timeoutTask;
//
//        // Track which backups have ACKed by their base port
//        final ConcurrentHashMap<Integer, Boolean> ackedPorts = new ConcurrentHashMap<>();
//
//        ReplicationState(long repId, int needed, byte[] packet,
//                         List<String> backups, Consumer<Boolean> onComplete) {
//            this.repId      = repId;
//            this.needed     = needed;
//            this.packet     = packet;
//            this.backups    = backups;
//            this.onComplete = onComplete;
//        }
//
//        /** Called when a backup ACKs. backupPort identifies which backup. */
//        void ack(int backupPort) {
//            // Only count each backup once (handles double-ACK dedup)
//            if (ackedPorts.putIfAbsent(backupPort, Boolean.TRUE) == null) {
//                if (successes.incrementAndGet() == needed) {
//                    ScheduledFuture<?> t = timeoutTask;
//                    if (t != null) t.cancel(false);
//                    pendingReplications.remove(repId);
//                    Thread.ofVirtual().start(() -> onComplete.accept(true));
//                }
//            }
//        }
//
//        /** Called by scheduler on timeout. Retries only missing backups. */
//        void timeout() {
//            if (successes.get() >= needed) return;
//            int attempt = attempts.incrementAndGet();
//            if (attempt < MAX_ATTEMPTS) {
//                // Build list of backups that haven't ACKed
//                List<String> missing = new ArrayList<>();
//                for (String b : backups) {
//                    int bPort = extractPort(b);
//                    if (!ackedPorts.containsKey(bPort)) missing.add(b);
//                }
//                if (!missing.isEmpty()) {
//                    sendToAll(packet, missing);
//                }
//                // Exponential backoff: 30, 60, 120
//                int delay = BASE_RETRY_MS * (1 << (attempt - 1));
//                timeoutTask = scheduler.schedule(this::timeout,
//                        delay, TimeUnit.MILLISECONDS);
//            } else {
//                pendingReplications.remove(repId);
//                Thread.ofVirtual().start(() -> onComplete.accept(false));
//            }
//        }
//    }
//
//    // ── Fields ────────────────────────────────────────────────────────────────
//    private final int     port;
//    private final KVStore store;
//
//    // Pending replications keyed by repId
//    private final ConcurrentHashMap<Long, ReplicationState> pendingReplications
//            = new ConcurrentHashMap<>();
//    private final AtomicLong repIdGen = new AtomicLong(0);
//
//    // Send socket pool
//    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
//    private final AtomicInteger    sendRobin   = new AtomicInteger(0);
//
//    // DNS cache — resolve each backup once
//    private final ConcurrentHashMap<String, InetSocketAddress> resolvedBackups
//            = new ConcurrentHashMap<>();
//
//    // Pre-allocated ACK buffer per thread (13 bytes)
//    private final ThreadLocal<byte[]> ackBuf = ThreadLocal.withInitial(() -> new byte[ACK_SIZE]);
//
//    // Scheduler for replication timeouts
//    private final ScheduledExecutorService scheduler =
//            Executors.newScheduledThreadPool(2);
//
//    // Platform thread pool for receive loops
//    private final ExecutorService receiverExecutor =
//            Executors.newFixedThreadPool(NUM_RECEIVERS);
//
//    private volatile boolean running = false;
//
//    // ── Stats (remove after tuning) ──────────────────────────────────────────
//    private final AtomicLong totalSendNanos    = new AtomicLong(0);
//    private final AtomicLong totalBuildNanos   = new AtomicLong(0);
//    private final AtomicLong totalReplicaCalls = new AtomicLong(0);
//    private final AtomicLong quorumSuccesses   = new AtomicLong(0);
//    private final AtomicLong quorumTimeouts    = new AtomicLong(0);
//    private final AtomicLong backupWriteCount  = new AtomicLong(0);
//    private final AtomicLong backupWriteNanos  = new AtomicLong(0);
//
//    // ── Constructor ───────────────────────────────────────────────────────────
//    public ReplicaManager(int port, KVStore store) throws IOException {
//        this.port  = port;
//        this.store = store;
//        for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
//            sendSockets[i] = new DatagramSocket();
//        }
//    }
//
//    // ── Lifecycle ─────────────────────────────────────────────────────────────
//    public void start() {
//        running = true;
//        for (int i = 0; i < NUM_RECEIVERS; i++) {
//            receiverExecutor.submit(this::receiveLoop);
//        }
//        System.err.println("[ReplicaManager] Listening on port " + (port + REPLICA_PORT_OFFSET));
//    }
//
//    public void stop() {
//        running = false;
//        receiverExecutor.shutdownNow();
//        scheduler.shutdownNow();
//        for (DatagramSocket s : sendSockets) if (s != null) s.close();
//    }
//
//    // ── Receive loop (platform threads, SO_REUSEPORT) ────────────────────────
//    private void receiveLoop() {
//        try {
//            DatagramChannel channel = DatagramChannel.open();
//            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
//            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
//            DatagramSocket recvSocket = channel.socket();
//
//            byte[]         buf    = new byte[16384];
//            DatagramPacket packet = new DatagramPacket(buf, buf.length);
//
//            while (running) {
//                try {
//                    recvSocket.receive(packet);
//                    int len = packet.getLength();
//                    if (len < 1) continue;
//
//                    byte msgType = buf[0];
//
//                    if (msgType == MSG_REPLICA_ACK) {
//                        // Primary side: backup is ACKing
//                        // 13-byte ACK: type(1) + repId(8) + backupPort(4)
//                        if (len < ACK_SIZE) continue;
//                        long repId     = readLong(buf, 1);
//                        int  backupPort = readInt(buf, 9);
//                        ReplicationState state = pendingReplications.get(repId);
//                        if (state != null) state.ack(backupPort);
//
//                    } else if (msgType == MSG_REPLICA_WRITE) {
//                        // Backup side: apply write INLINE — 11μs is fast,
//                        // no virtual thread spawn so receiver drains buffer faster
////                        handleWrite(buf, len, packet.getAddress());
//                        byte[]      data   = new byte[len];
//                        System.arraycopy(buf, 0, data, 0, len);
//                        InetAddress sender = packet.getAddress();
//                        Thread.ofVirtual().start(() -> handleWrite(data, len, sender));
//                    }
//
//                } catch (Exception ignored) {}
//            }
//        } catch (Exception e) {
//            if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
//        }
//    }
//
//    // ── Backup side: apply write and double-ACK ──────────────────────────────
//    private void handleWrite(byte[] buf, int len, InetAddress sender) {
//        try {
//            long t0 = System.nanoTime();
//
//            if (len < 18) return;
//            long repId       = readLong(buf, 1);
//            int  primaryPort = readInt(buf, 9);
//            byte command     = buf[13];
//            int  keyLen      = readInt(buf, 14);
//            if (len < 18 + keyLen) return;
//
//            ByteString key    = ByteString.copyFrom(buf, 18, keyLen);
//            int        offset = 18 + keyLen;
//
//            if (command == 0x01) {
//                if (len < offset + 4) return;
//                int valLen = readInt(buf, offset); offset += 4;
//                if (len < offset + valLen) return;
//                byte[] val = new byte[valLen];
//                System.arraycopy(buf, offset, val, 0, valLen);
//                store.replicaPut(key, val);
//            } else if (command == 0x03) {
//                store.replicaDelete(key);
//            }
//
//            // Double ACK — 13 bytes each, negligible cost, halves ACK loss
//            sendAck(repId, sender, primaryPort);
//
//
//            // Stats
//            long count = backupWriteCount.incrementAndGet();
//            backupWriteNanos.addAndGet(System.nanoTime() - t0);
//            if (count % 5000 == 0) {
//                System.err.println("[BackupWrite] avg=" + (backupWriteNanos.get() / count / 1000)
//                        + "us count=" + count);
//            }
//
//        } catch (Exception e) {
//            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
//        }
//    }
//
//    private void sendAck(long repId, InetAddress sender, int primaryPort) {
//        try {
//            byte[] ack = ackBuf.get();
//            ack[0] = MSG_REPLICA_ACK;
//            writeLong(ack, 1, repId);
//            writeInt(ack, 9, port);  // backup's base port as identity
//            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
//            s.send(new DatagramPacket(ack, ACK_SIZE, sender, primaryPort));
//        } catch (Exception ignored) {}
//    }
//
//    // ── Primary side: event-driven replication ───────────────────────────────
//    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
//                               List<String> backups, Consumer<Boolean> onComplete) {
//        if (backups.isEmpty()) {
//            onComplete.accept(true);
//            return;
//        }
//
//        long count = totalReplicaCalls.incrementAndGet();
//        long repId = repIdGen.incrementAndGet();
//        int  needed = Math.min(3, backups.size());
//
//        // Wrap callback to track stats
//        Consumer<Boolean> tracked = (success) -> {
//            if (success) quorumSuccesses.incrementAndGet();
//            else         quorumTimeouts.incrementAndGet();
//            onComplete.accept(success);
//        };
//
//        long t0 = System.nanoTime();
//        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
//        totalBuildNanos.addAndGet(System.nanoTime() - t0);
//
//        if (packet == null) {
//            onComplete.accept(false);
//            return;
//        }
//
//        ReplicationState state = new ReplicationState(
//                repId, needed, packet, backups, tracked);
//        pendingReplications.put(repId, state);
//
//        long t2 = System.nanoTime();
//        sendToAll(packet, backups);
//        totalSendNanos.addAndGet(System.nanoTime() - t2);
//
//        // First timeout at BASE_RETRY_MS (30ms)
//        state.timeoutTask = scheduler.schedule(
//                state::timeout, BASE_RETRY_MS, TimeUnit.MILLISECONDS);
//
//        // Print stats every 10000 calls
//        if (count % 10000 == 0) {
//            System.err.println("[ReplicaStats] calls=" + count
//                    + " avgBuild=" + (totalBuildNanos.get() / count / 1000) + "us"
//                    + " avgSend=" + (totalSendNanos.get() / count / 1000) + "us"
//                    + " quorumOK=" + quorumSuccesses.get()
//                    + " quorumFail=" + quorumTimeouts.get()
//                    + " pending=" + pendingReplications.size());
//        }
//    }
//
//    // ── Send helpers ─────────────────────────────────────────────────────────
//    private void sendToAll(byte[] packet, List<String> backups) {
//        for (String backup : backups) {
//            try {
//                InetSocketAddress dst = resolveBackup(backup);
//                DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
//                s.send(new DatagramPacket(packet, packet.length, dst.getAddress(), dst.getPort()));
//            } catch (Exception e) {
//                System.err.println("[ReplicaManager] Send failed to " + backup);
//            }
//        }
//    }
//
//    private InetSocketAddress resolveBackup(String backup) {
//        return resolvedBackups.computeIfAbsent(backup, b -> {
//            try {
//                String[] parts = b.split(":");
//                return new InetSocketAddress(
//                        InetAddress.getByName(parts[0]),
//                        Integer.parseInt(parts[1]) + REPLICA_PORT_OFFSET);
//            } catch (Exception e) { throw new RuntimeException(e); }
//        });
//    }
//
//    // ── Packet builder ───────────────────────────────────────────────────────
//    private byte[] buildReplicaPacket(long repId, byte command,
//                                      byte[] key, byte[] storedValue) {
//        try {
//            int size = 1 + 8 + 4 + 1 + 4 + key.length
//                    + (command == 0x01 && storedValue != null
//                    ? 4 + storedValue.length : 0);
//
//            byte[] buf = new byte[size];
//            int i = 0;
//
//            buf[i++] = MSG_REPLICA_WRITE;
//            writeLong(buf, i, repId);                       i += 8;
//            writeInt(buf, i, port + REPLICA_PORT_OFFSET);   i += 4;
//            buf[i++] = command;
//            writeInt(buf, i, key.length);                   i += 4;
//            System.arraycopy(key, 0, buf, i, key.length);  i += key.length;
//
//            if (command == 0x01 && storedValue != null) {
//                writeInt(buf, i, storedValue.length);       i += 4;
//                System.arraycopy(storedValue, 0, buf, i, storedValue.length);
//            }
//
//            return buf;
//        } catch (Exception e) {
//            System.err.println("[ReplicaManager] Build packet error: " + e.getMessage());
//            return null;
//        }
//    }
//
//    // ── Utility ──────────────────────────────────────────────────────────────
//    private static int extractPort(String address) {
//        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
//    }
//
//    // ── Wire helpers ─────────────────────────────────────────────────────────
//    private static long readLong(byte[] b, int i) {
//        return (((long) b[i]     & 0xff) << 56) |
//                (((long) b[i + 1] & 0xff) << 48) |
//                (((long) b[i + 2] & 0xff) << 40) |
//                (((long) b[i + 3] & 0xff) << 32) |
//                (((long) b[i + 4] & 0xff) << 24) |
//                (((long) b[i + 5] & 0xff) << 16) |
//                (((long) b[i + 6] & 0xff) <<  8) |
//                (((long) b[i + 7] & 0xff));
//    }
//
//    private static int readInt(byte[] b, int i) {
//        return (((int) b[i]     & 0xff) << 24) |
//                (((int) b[i + 1] & 0xff) << 16) |
//                (((int) b[i + 2] & 0xff) <<  8) |
//                (((int) b[i + 3] & 0xff));
//    }
//
//    private static void writeLong(byte[] b, int i, long v) {
//        b[i]     = (byte) (v >> 56);
//        b[i + 1] = (byte) (v >> 48);
//        b[i + 2] = (byte) (v >> 40);
//        b[i + 3] = (byte) (v >> 32);
//        b[i + 4] = (byte) (v >> 24);
//        b[i + 5] = (byte) (v >> 16);
//        b[i + 6] = (byte) (v >>  8);
//        b[i + 7] = (byte)  v;
//    }
//
//    private static void writeInt(byte[] b, int i, int v) {
//        b[i]     = (byte) (v >> 24);
//        b[i + 1] = (byte) (v >> 16);
//        b[i + 2] = (byte) (v >>  8);
//        b[i + 3] = (byte)  v;
//    }
//
//}

package com.g23.CPEN431.A11;

import com.google.protobuf.ByteString;

import java.io.*;
import java.net.*;
import java.nio.channels.DatagramChannel;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Event-driven UDP replication for RF=4.
 *
 * Key design changes for speed:
 *  - needed=2 (quorum of 2, not 3) — any 1 slow backup can't block you
 *  - Inline backup writes — no virtual thread spawn on backup side
 *  - Bitmask ACK dedup instead of ConcurrentHashMap per state
 *  - Pre-resolved InetSocketAddress[] per ReplicationState
 *  - Targeted retries — only resend to backups that haven't ACKed
 *  - Exponential backoff: 50ms, 100ms, fail (150ms total budget)
 *  - Single send socket pool for both ACKs and replica writes
 *  - SO_REUSEPORT on all 8 receive sockets
 *
 * Wire format (primary → backup):
 *  byte    MSG_REPLICA_WRITE (0xFE)
 *  long    replicationId     (8)
 *  int     primaryAckPort    (4) = port + 4000
 *  byte    command           (1) = 0x01 PUT, 0x03 DELETE
 *  int     keyLen            (4)
 *  bytes   key
 *  int     valLen            (4, PUT only)
 *  bytes   val               (PUT only)
 *
 * Wire format (backup → primary):
 *  byte    MSG_REPLICA_ACK   (0xFF)
 *  long    replicationId     (8)
 *  int     backupPort        (4) = backup's base port, used as identity
 *
 * AI was used in implementation
 */
public class ReplicaManager {

    // ── Constants ─────────────────────────────────────────────────────────────
    public  static final int  REPLICA_PORT_OFFSET = 4000;
    private static final byte MSG_REPLICA_WRITE   = (byte) 0xFE;
    private static final byte MSG_REPLICA_ACK     = (byte) 0xFF;

    private static final int  BASE_RETRY_MS    = 50;  // first retry at 50ms
    private static final int  MAX_ATTEMPTS     = 3;   // 50ms, 100ms, fail = 150ms total
    private static final int  NUM_RECEIVERS    = 8;
    private static final int  NUM_SEND_SOCKETS = 8;
    private static final int  SOCKET_BUF_SIZE  = 4 * 1024 * 1024;
    private static final int  ACK_SIZE         = 13;  // 1 + 8 + 4

    // ── ReplicationState ──────────────────────────────────────────────────────
    private class ReplicationState {
        final long                  repId;
        final int                   needed;
        final byte[]                packet;
        final List<String>          backups;
        final InetSocketAddress[]   resolvedDsts;   // pre-resolved, no map lookup on retry
        final AtomicInteger         successes  = new AtomicInteger(0);
        final AtomicInteger         attempts   = new AtomicInteger(0);
        final AtomicInteger         ackedMask  = new AtomicInteger(0); // bit per backup
        final Consumer<Boolean>     onComplete;
        volatile ScheduledFuture<?> timeoutTask;

        ReplicationState(long repId, int needed, byte[] packet,
                         List<String> backups, Consumer<Boolean> onComplete) {
            this.repId      = repId;
            this.needed     = needed;
            this.packet     = packet;
            this.backups    = backups;
            this.onComplete = onComplete;

            // Pre-resolve all backup addresses once at construction
            this.resolvedDsts = new InetSocketAddress[backups.size()];
            for (int i = 0; i < backups.size(); i++) {
                resolvedDsts[i] = resolveBackup(backups.get(i));
            }
        }

        /**
         * Called when a backup ACKs. backupPort identifies which backup.
         * Uses bitmask so each backup is only counted once (dedup handles double-ACK).
         */
        void ack(int backupPort) {
            // Find which index this backup is
             int  bit = -1;
            for (int i = 0; i < backups.size(); i++) {
                if (extractPort(backups.get(i)) == backupPort) {
                    bit = 1 << i;
                    break;
                }
            }
            if (bit == -1) return; // unknown backup

            // CAS to set bit — only count if this is the first ACK from this backup
            final int finalBit = bit;
            int prev = ackedMask.getAndUpdate(m -> m | finalBit);
            if ((prev & finalBit) == 0) {
                // First ACK from this backup
                if (successes.incrementAndGet() == needed) {
                    ScheduledFuture<?> t = timeoutTask;
                    if (t != null) t.cancel(false);
                    pendingReplications.remove(repId);
                    Thread.ofVirtual().start(() -> onComplete.accept(true));
                }
            }
        }

        /**
         * Called by scheduler on timeout.
         * Only retries backups that have NOT yet ACKed (targeted retry).
         */
        void timeout() {
            if (successes.get() >= needed) return;
            int attempt = attempts.incrementAndGet();
            if (attempt < MAX_ATTEMPTS) {
                // Only resend to backups that haven't ACKed
                int mask = ackedMask.get();
                for (int i = 0; i < backups.size(); i++) {
                    if ((mask & (1 << i)) == 0) {
                        sendOne(packet, resolvedDsts[i]);
                    }
                }
                // Exponential backoff: 50ms, 100ms
                int delay = BASE_RETRY_MS * (1 << (attempt - 1));
                timeoutTask = scheduler.schedule(this::timeout, delay, TimeUnit.MILLISECONDS);
            } else {
                pendingReplications.remove(repId);
                Thread.ofVirtual().start(() -> onComplete.accept(false));
            }
        }
    }

    // ── Fields ────────────────────────────────────────────────────────────────
    private final int     port;
    private final KVStore store;

    private final ConcurrentHashMap<Long, ReplicationState> pendingReplications
            = new ConcurrentHashMap<>();
    private final AtomicLong repIdGen = new AtomicLong(0);

    // Single send socket pool for both ACKs and replica packets
    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
    private final AtomicInteger    sendRobin   = new AtomicInteger(0);

    // DNS cache — resolve each backup once
    private final ConcurrentHashMap<String, InetSocketAddress> resolvedBackups
            = new ConcurrentHashMap<>();

    // Pre-allocated ACK buffer per thread (13 bytes — no allocation per ACK)
    private final ThreadLocal<byte[]> ackBuf = ThreadLocal.withInitial(() -> new byte[ACK_SIZE]);

    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(2, r -> {
                Thread t = new Thread(r, "Replica-Scheduler");
                t.setDaemon(true);
                return t;
            });

    private final ExecutorService receiverExecutor =
            Executors.newFixedThreadPool(NUM_RECEIVERS, r -> {
                Thread t = new Thread(r, "Replica-Receiver");
                t.setDaemon(true);
                return t;
            });

    private volatile boolean running = false;

    // ── Stats ─────────────────────────────────────────────────────────────────
    private final AtomicLong totalReplicaCalls = new AtomicLong(0);
    private final AtomicLong quorumSuccesses   = new AtomicLong(0);
    private final AtomicLong quorumTimeouts    = new AtomicLong(0);
    private final AtomicLong backupWriteCount  = new AtomicLong(0);
    private final AtomicLong backupWriteNanos  = new AtomicLong(0);

    // ── Constructor ───────────────────────────────────────────────────────────
    public ReplicaManager(int port, KVStore store) throws IOException {
        this.port  = port;
        this.store = store;
        for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
            sendSockets[i] = new DatagramSocket();
            sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
        }
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────
    public void start() {
        running = true;
        for (int i = 0; i < NUM_RECEIVERS; i++) {
            receiverExecutor.submit(this::receiveLoop);
        }
        System.err.println("[ReplicaManager] Listening on port " + (port + REPLICA_PORT_OFFSET));
    }

    public void stop() {
        running = false;
        receiverExecutor.shutdownNow();
        scheduler.shutdownNow();
        for (DatagramSocket s : sendSockets) if (s != null) s.close();
    }

    // ── Receive loop (platform threads, SO_REUSEPORT) ─────────────────────────
    private void receiveLoop() {
        try {
            DatagramChannel channel = DatagramChannel.open();
            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
            channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
            DatagramSocket recvSocket = channel.socket();

            // Two buffers — alternate between them so inline writes don't clobber recv buffer
            byte[][] bufs = { new byte[16384], new byte[16384] };
            int bufIdx = 0;
            DatagramPacket packet = new DatagramPacket(bufs[bufIdx], bufs[bufIdx].length);

            while (running) {
                try {
                    recvSocket.receive(packet);
                    int len = packet.getLength();
                    if (len < 1) continue;

                    byte[] buf     = bufs[bufIdx];
                    byte   msgType = buf[0];

                    if (msgType == MSG_REPLICA_ACK) {
                        // Fast path: inline, zero allocation
                        // 13-byte ACK: type(1) + repId(8) + backupPort(4)
                        if (len < ACK_SIZE) continue;
                        long repId      = readLong(buf, 1);
                        int  backupPort = readInt(buf, 9);
                        ReplicationState state = pendingReplications.get(repId);
                        if (state != null) state.ack(backupPort);

                    } else if (msgType == MSG_REPLICA_WRITE) {
                        // Inline write, flip buffer for next receive
                        InetAddress sender = packet.getAddress();
                        bufIdx = 1 - bufIdx;
                        packet.setData(bufs[bufIdx], 0, bufs[bufIdx].length);
                        handleWrite(buf, len, sender);
                    }

                } catch (Exception ignored) {}
            }
        } catch (Exception e) {
            if (running) System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
        }
    }

    // ── Backup side: apply write and ACK ─────────────────────────────────────
    private void handleWrite(byte[] buf, int len, InetAddress sender) {
        try {
            long t0 = System.nanoTime();

            if (len < 18) return;
            long repId       = readLong(buf, 1);
            int  primaryPort = readInt(buf, 9);
            byte command     = buf[13];
            int  keyLen      = readInt(buf, 14);
            if (len < 18 + keyLen) return;

            ByteString key    = ByteString.copyFrom(buf, 18, keyLen);
            int        offset = 18 + keyLen;

            if (command == 0x01) {
                if (len < offset + 4) return;
                int valLen = readInt(buf, offset); offset += 4;
                if (len < offset + valLen) return;
                byte[] val = new byte[valLen];
                System.arraycopy(buf, offset, val, 0, valLen);
                store.replicaPut(key, val);
            } else if (command == 0x03) {
                store.replicaDelete(key);
            }

            sendAck(repId, sender, primaryPort);

            // Stats
            long count = backupWriteCount.incrementAndGet();
            backupWriteNanos.addAndGet(System.nanoTime() - t0);
            if (count % 5000 == 0) {
                System.err.println("[BackupWrite] avg=" +
                        (backupWriteNanos.get() / count / 1000) + "us count=" + count);
            }

        } catch (Exception e) {
            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
        }
    }

    private void sendAck(long repId, InetAddress sender, int primaryPort) {
        try {
            byte[] ack = ackBuf.get(); // thread-local, no allocation
            ack[0] = MSG_REPLICA_ACK;
            writeLong(ack, 1, repId);
            writeInt(ack, 9, port); // backup's base port as identity
            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
            s.send(new DatagramPacket(ack, ACK_SIZE, sender, primaryPort));
        } catch (Exception ignored) {}
    }

    // ── Primary side: event-driven replication ───────────────────────────────

    /**
     * Send write to all backups, fire onComplete(true) when quorum (2) ACKs,
     * or onComplete(false) after MAX_ATTEMPTS timeouts.
     * Never blocks the calling thread.
     */
    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
                               List<String> backups, Consumer<Boolean> onComplete) {
        if (backups.isEmpty()) {
            onComplete.accept(true);
            return;
        }

        long count  = totalReplicaCalls.incrementAndGet();
        long repId  = repIdGen.incrementAndGet();
        int  needed = Math.min(3, backups.size());

        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
        if (packet == null) {
            onComplete.accept(false);
            return;
        }

        Consumer<Boolean> tracked = success -> {
            if (success) quorumSuccesses.incrementAndGet();
            else         quorumTimeouts.incrementAndGet();
            onComplete.accept(success);
        };

        ReplicationState state = new ReplicationState(
                repId, needed, packet, backups, tracked);
        pendingReplications.put(repId, state);

        // Send to all backups immediately using pre-resolved addresses
        for (InetSocketAddress dst : state.resolvedDsts) {
            sendOne(packet, dst);
        }

        // Schedule first timeout at BASE_RETRY_MS
        state.timeoutTask = scheduler.schedule(
                state::timeout, BASE_RETRY_MS, TimeUnit.MILLISECONDS);

        // Stats every 10k calls
        if (count % 10000 == 0) {
            System.err.printf("[ReplicaStats] calls=%d quorumOK=%d quorumFail=%d pending=%d%n",
                    count, quorumSuccesses.get(), quorumTimeouts.get(),
                    pendingReplications.size());
        }
    }

    // ── Send helpers ─────────────────────────────────────────────────────────
    private void sendOne(byte[] packet, InetSocketAddress dst) {
        try {
            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() & (NUM_SEND_SOCKETS - 1)];
            s.send(new DatagramPacket(packet, packet.length, dst.getAddress(), dst.getPort()));
        } catch (Exception e) {
            System.err.println("[ReplicaManager] Send failed to " + dst);
        }
    }

    private InetSocketAddress resolveBackup(String backup) {
        return resolvedBackups.computeIfAbsent(backup, b -> {
            try {
                String[] parts = b.split(":");
                return new InetSocketAddress(
                        InetAddress.getByName(parts[0]),
                        Integer.parseInt(parts[1]) + REPLICA_PORT_OFFSET);
            } catch (Exception e) {
                throw new RuntimeException("Cannot resolve: " + b, e);
            }
        });
    }

    // ── Packet builder ───────────────────────────────────────────────────────
    private byte[] buildReplicaPacket(long repId, byte command,
                                      byte[] key, byte[] storedValue) {
        try {
            int size = 1 + 8 + 4 + 1 + 4 + key.length
                    + (command == 0x01 && storedValue != null
                    ? 4 + storedValue.length : 0);

            byte[] buf = new byte[size];
            int i = 0;
            buf[i++] = MSG_REPLICA_WRITE;
            writeLong(buf, i, repId);                        i += 8;
            writeInt(buf, i, port + REPLICA_PORT_OFFSET);    i += 4;
            buf[i++] = command;
            writeInt(buf, i, key.length);                    i += 4;
            System.arraycopy(key, 0, buf, i, key.length);   i += key.length;
            if (command == 0x01 && storedValue != null) {
                writeInt(buf, i, storedValue.length);        i += 4;
                System.arraycopy(storedValue, 0, buf, i, storedValue.length);
            }
            return buf;
        } catch (Exception e) {
            System.err.println("[ReplicaManager] Build packet error: " + e.getMessage());
            return null;
        }
    }

    // ── Utility ──────────────────────────────────────────────────────────────
    private static int extractPort(String address) {
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
    }

    // ── Wire helpers ─────────────────────────────────────────────────────────
    private static long readLong(byte[] b, int i) {
        return ((long)(b[i]   & 0xff) << 56) | ((long)(b[i+1] & 0xff) << 48)
                | ((long)(b[i+2] & 0xff) << 40) | ((long)(b[i+3] & 0xff) << 32)
                | ((long)(b[i+4] & 0xff) << 24) | ((long)(b[i+5] & 0xff) << 16)
                | ((long)(b[i+6] & 0xff) <<  8) |  (long)(b[i+7] & 0xff);
    }

    private static int readInt(byte[] b, int i) {
        return ((b[i]   & 0xff) << 24) | ((b[i+1] & 0xff) << 16)
                | ((b[i+2] & 0xff) <<  8) |  (b[i+3] & 0xff);
    }

    private static void writeLong(byte[] b, int i, long v) {
        b[i]   = (byte)(v >> 56); b[i+1] = (byte)(v >> 48);
        b[i+2] = (byte)(v >> 40); b[i+3] = (byte)(v >> 32);
        b[i+4] = (byte)(v >> 24); b[i+5] = (byte)(v >> 16);
        b[i+6] = (byte)(v >>  8); b[i+7] = (byte) v;
    }

    private static void writeInt(byte[] b, int i, int v) {
        b[i]   = (byte)(v >> 24); b[i+1] = (byte)(v >> 16);
        b[i+2] = (byte)(v >>  8); b[i+3] = (byte) v;
    }
}