

package com.g23.CPEN431.A11;

import com.google.protobuf.ByteString;

import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.zip.CRC32;

/**
 * Handles key migration when a node rejoins the cluster.
 *
 * Outbound migrations run through a fixed-size executor (pool = 4 threads).
 * Work queues naturally — no semaphore blocking, no thread starvation.
 * migrateBlocking() is used by recoverNode which must wait for completion
 * before adding the rejoined node to the ring.
 *
 * AI was used in implementation
 */
public class MigrationManager {

    private static final int  MIGRATION_PORT_OFFSET  = 2000;
    private static final int  CONNECTION_TIMEOUT_MS  = 2000;
    private static final int  SOCKET_READ_TIMEOUT_MS = 5000;
    private static final long MIGRATION_CACHE_TTL_MS = 30_000;
    private static final int  MAX_CONCURRENT_BULK_PUTS = 5;
    private static final int  MAX_CONCURRENT_SENDS_PER_TARGET = 1;
//    private static final int  SERVER_BACKLOG         = 65536;
    private static final int  MAX_ATTEMPTS           = 3;
    private static final long RETRY_BASE_MS          = 200;

    private static final byte MSG_MIGRATION_DATA = 0x07;
    private static final byte MSG_MIGRATION_ACK  = 0x08;

    private final String  myAddress;
    private final int     port;
    private final KVStore kvStore;
    private static final int NUM_ACCEPTORS = 1;
    // Bounded executor — queues work naturally, no blocking
    private final ExecutorService migrationExecutor =
            Executors.newFixedThreadPool(8, r -> {
                Thread t = new Thread(r, "Migration-Sender");
                t.setDaemon(true);
                return t;
            });
//            Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory());

    // Optional reference for isAlive() checks — set after construction
    private volatile EpidemicMembership epidemic;

    private final ConcurrentHashMap<Long, Long> processedMigrations
            = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Semaphore> targetSendPermits
            = new ConcurrentHashMap<>();
    private final Semaphore bulkPutPermits = new Semaphore(MAX_CONCURRENT_BULK_PUTS);

    private ServerSocket     serverSocket;
    private volatile boolean running = false;

    public MigrationManager(String myAddress, int port, KVStore kvStore) {
        this.myAddress = myAddress;
        this.port      = port;
        this.kvStore   = kvStore;
    }

    public void setEpidemic(EpidemicMembership epidemic) {
        this.epidemic = epidemic;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    public void start() throws IOException {
        running      = true;
        serverSocket = new ServerSocket(port + MIGRATION_PORT_OFFSET);
        Thread.ofVirtual()
                .name("Migration-Acceptor")
                .start(this::acceptLoop);
        System.err.println("[Migration] Listening on port " + (port + MIGRATION_PORT_OFFSET));
    }

    public void stop() {
        running = false;
        migrationExecutor.shutdownNow();
        try { if (serverSocket != null) serverSocket.close(); } catch (Exception ignored) {}
    }

    // ── Receiver ──────────────────────────────────────────────────────────────

    private void acceptLoop() {
        while (running) {
            try {
                Socket conn = serverSocket.accept();
                Thread.ofVirtual()
                        .name("Migration-Receiver")
                        .start(() -> handleIncoming(conn));
            } catch (SocketException e) {
                if (running) e.printStackTrace();
                break;
            } catch (Exception ignored) {}
        }
    }

    private void handleIncoming(Socket conn) {
        try (conn) {
            conn.setSoTimeout(SOCKET_READ_TIMEOUT_MS);
            DataInputStream  in  = new DataInputStream(conn.getInputStream());
            DataOutputStream out = new DataOutputStream(conn.getOutputStream());

            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream      buf  = new DataOutputStream(baos);

            byte msgType = in.readByte();
            if (msgType != MSG_MIGRATION_DATA) {
                System.err.println("[Migration] Unexpected message type: " + msgType);
                return;
            }
            buf.writeByte(msgType);

            long migrationId = in.readLong();
            buf.writeLong(migrationId);

            int numEntries = in.readInt();
            buf.writeInt(numEntries);

            Map<ByteString, byte[]> entries = new HashMap<>(numEntries);
            for (int i = 0; i < numEntries; i++) {
                int keyLen = in.readInt(); buf.writeInt(keyLen);
                byte[] key = new byte[keyLen]; in.readFully(key); buf.write(key);
                int valLen = in.readInt(); buf.writeInt(valLen);
                byte[] val = new byte[valLen]; in.readFully(val); buf.write(val);
                entries.put(ByteString.copyFrom(key), val);
            }
            buf.flush();

            long receivedChecksum = in.readLong();
            CRC32 crc = new CRC32();
            crc.update(baos.toByteArray());

            if (crc.getValue() != receivedChecksum) {
                System.err.println("[Migration] Checksum mismatch migrationId=" + migrationId);
                return;
            }

            long now = System.currentTimeMillis();
            processedMigrations.entrySet()
                    .removeIf(e -> now - e.getValue() > MIGRATION_CACHE_TTL_MS);

            if (processedMigrations.containsKey(migrationId)) {
                out.writeByte(MSG_MIGRATION_ACK);
                out.writeLong(migrationId);
                out.flush();
                return;
            }

            bulkPutPermits.acquire();
            try {
                kvStore.bulkPut(entries);
                processedMigrations.put(migrationId, now);
                System.err.println("[Migration] Received " + entries.size() +
                        " keys, migrationId=" + migrationId);

                out.writeByte(MSG_MIGRATION_ACK);
                out.writeLong(migrationId);
                out.flush();
            } finally {
                bulkPutPermits.release();
            }

        } catch (Exception e) {
            System.err.println("[Migration] Receive failed: " + e.getMessage());
        }
    }

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Blocking migrate — caller waits for completion.
     * Used by recoverNode before adding rejoined node to ring.
     * Returns true if migration succeeded or node went dead.
     */
    public boolean migrateBlocking(String targetAddr, Map<ByteString, byte[]> entries) {
        if (entries.isEmpty()) return true;
        Map<ByteString, byte[]> safe = filterNulls(entries, "[Migrate]", targetAddr);
        if (safe.isEmpty()) return true;
        return sendWithRetry(targetAddr, safe, "[Migrate]");
    }

    /**
     * Non-blocking migrate — submits to executor and returns immediately.
     * Use for fire-and-forget migrations.
     */
    public void migrate(String targetAddr, Map<ByteString, byte[]> entries) {
        if (entries.isEmpty()) return;
        Map<ByteString, byte[]> safe = filterNulls(entries, "[Migrate]", targetAddr);
        if (safe.isEmpty()) return;
        migrationExecutor.submit(() -> sendWithRetry(targetAddr, safe, "[Migrate]"));
    }

    /**
     * Non-blocking sendCopy — submits to executor and returns immediately.
     * Used by reReplicateAfterDeath.
     */
    public void sendCopy(String targetAddr, Map<ByteString, byte[]> entries) {
        if (entries.isEmpty()) return;
        Map<ByteString, byte[]> safe = filterNulls(entries, "[SendCopy]", targetAddr);
        if (safe.isEmpty()) return;
        migrationExecutor.submit(() -> sendWithRetry(targetAddr, safe, "[SendCopy]"));
    }

    // ── Core retry logic ──────────────────────────────────────────────────────

    private boolean sendWithRetry(String targetAddr, Map<ByteString, byte[]> safe,
                                  String prefix) {
        Semaphore targetPermit = targetSendPermits.computeIfAbsent(
                targetAddr, ignored -> new Semaphore(MAX_CONCURRENT_SENDS_PER_TARGET));
        try {
            targetPermit.acquire();
            for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
                // Abort early if node went dead
                EpidemicMembership ep = epidemic;
                if (ep != null && !ep.isAlive(targetAddr)) {
                    System.err.println(prefix + " " + targetAddr + " is dead, aborting");
                    return false;
                }

                long migrationId = ((long) port << 32) |
                        (ThreadLocalRandom.current().nextInt() & 0xFFFFFFFFL);

                if (attempt == 1) {
                    System.err.println(prefix + " Sending " + safe.size() +
                            " keys to " + targetAddr);
                } else {
                    System.err.println(prefix + " Retry " + attempt + "/" + MAX_ATTEMPTS +
                            " to " + targetAddr);
                }

                boolean success = doSend(targetAddr, safe, migrationId, prefix);
                if (success) return true;

                if (attempt < MAX_ATTEMPTS) {
                    try { Thread.sleep(RETRY_BASE_MS * attempt); }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } finally {
            targetPermit.release();
        }
        System.err.println(prefix + " GAVE UP after " + MAX_ATTEMPTS +
                " attempts to " + targetAddr);
        return false;
    }

    private boolean doSend(String targetAddr, Map<ByteString, byte[]> safe,
                           long migrationId, String prefix) {
        String[]    parts      = targetAddr.split(":");
        InetAddress ip         = null;
        int         targetPort = 0;
        try {
            ip = InetAddress.getByName(parts[0]);
            targetPort = Integer.parseInt(parts[1]) + MIGRATION_PORT_OFFSET;
        } catch (Exception e) {
            System.err.println(prefix + " FAILED to resolve " + targetAddr + ": " + e.getMessage());
            return false;
        }

        try (Socket sock = new Socket()) {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream      buf  = new DataOutputStream(baos);

            buf.writeByte(MSG_MIGRATION_DATA);
            buf.writeLong(migrationId);
            buf.writeInt(safe.size());

            for (Map.Entry<ByteString, byte[]> entry : safe.entrySet()) {
                byte[] key = entry.getKey().toByteArray();
                byte[] val = entry.getValue();
                buf.writeInt(key.length); buf.write(key);
                buf.writeInt(val.length); buf.write(val);
            }
            buf.flush();

            byte[] payload = baos.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload);

            System.err.println("[Migration] Opening new TCP connection to " +
                    ip + ":" + targetPort);
            sock.connect(new InetSocketAddress(ip, targetPort), CONNECTION_TIMEOUT_MS);
            sock.setSoTimeout(SOCKET_READ_TIMEOUT_MS);

            DataOutputStream sockOut = new DataOutputStream(sock.getOutputStream());
            sockOut.write(payload);
            sockOut.writeLong(crc.getValue());
            sockOut.flush();

            DataInputStream sockIn = new DataInputStream(sock.getInputStream());
            byte ackType = sockIn.readByte();
            long ackedId = sockIn.readLong();

            if (ackType == MSG_MIGRATION_ACK && ackedId == migrationId) {
                System.err.println(prefix + " ACK from " + targetAddr);
                return true;
            } else {
                System.err.println(prefix + " Bad ack from " + targetAddr);
                return false;
            }

        } catch (ConnectException e) {
            System.err.println(prefix + " CONNECT FAILED to " + targetAddr);
            return false;
        } catch (SocketTimeoutException e) {
            System.err.println(prefix + " TIMEOUT from " + targetAddr);
            return false;
        } catch (EOFException e) {
            System.err.println(prefix + " EOF from " + targetAddr + " (will retry)");
            return false;
        } catch (SocketException e) {
            System.err.println(prefix + " SocketException to " + targetAddr +
                    ": " + e.getMessage());
            return false;
        } catch (Exception e) {
            System.err.println(prefix + " FAILED to " + targetAddr + ": " +
                    e.getClass().getSimpleName() + ": " + e.getMessage());
            return false;
        }
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Map<ByteString, byte[]> filterNulls(Map<ByteString, byte[]> entries,
                                                String prefix, String target) {
        int nulls = 0;
        Map<ByteString, byte[]> safe = new HashMap<>();
        for (Map.Entry<ByteString, byte[]> e : entries.entrySet()) {
            if (e.getKey() == null || e.getValue() == null) { nulls++; continue; }
            safe.put(e.getKey(), e.getValue());
        }
        if (nulls > 0)
            System.err.println(prefix + " WARNING: skipped " + nulls + " nulls for " + target);
        return safe;
    }

    private void closeQuietly(Socket s) {
        if (s != null) try { s.close(); } catch (Exception ignored) {}
    }
}
