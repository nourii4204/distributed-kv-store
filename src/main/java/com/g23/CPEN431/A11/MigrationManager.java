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
 * Design:
 *  - Sender side: connection pool (max 5 connections per target), single attempt (TCP guarantees delivery)
 *  - Receiver side: ServerSocket + virtual thread per connection, dedup cache
 *  - Migration port = base port + 2000
 *  - CRC32 checksum over full payload for corruption detection
 *
 * Wire format (sender → receiver):
 *  byte    MSG_MIGRATION_DATA
 *  long    migrationId  (sender port << 32 | random)
 *  int     numEntries
 *  for each entry:
 *    int   keyLen
 *    bytes key
 *    int   valLen
 *    bytes val
 *  long    crc32 checksum (over all bytes above)
 *
 * Wire format (receiver → sender):
 *  byte    MSG_MIGRATION_ACK
 *  long    migrationId
 *
 * AI was used in implementation
 */
public class MigrationManager {

    // ── Constants ─────────────────────────────────────────────────────────────
    private static final int  MIGRATION_PORT_OFFSET  = 2000;
    private static final int  MAX_POOL_SIZE          = 10;
    private static final int  CONNECTION_TIMEOUT_MS  = 5000;
    private static final int  SOCKET_READ_TIMEOUT_MS = 15000;
    private static final long MIGRATION_CACHE_TTL_MS = 30_000;

    // ── Message types ─────────────────────────────────────────────────────────
    private static final byte MSG_MIGRATION_DATA = 0x07;
    private static final byte MSG_MIGRATION_ACK  = 0x08;

    // ── Fields ────────────────────────────────────────────────────────────────
    private final String  myAddress;
    private final int     port;
    private final KVStore kvStore;

    // Sender connection pool: address -> queue of reusable sockets
    private final ConcurrentHashMap<String, ArrayBlockingQueue<Socket>> pool
            = new ConcurrentHashMap<>();

    // Receiver dedup cache: migrationId -> timestamp when processed
    private final ConcurrentHashMap<Long, Long> processedMigrations
            = new ConcurrentHashMap<>();

    private ServerSocket     serverSocket;
    private volatile boolean running = false;

    // ── Constructor ───────────────────────────────────────────────────────────
    public MigrationManager(String myAddress, int port, KVStore kvStore) {
        this.myAddress = myAddress;
        this.port      = port;
        this.kvStore   = kvStore;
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
        try {
            if (serverSocket != null) serverSocket.close();
        } catch (Exception ignored) {}

        pool.values().forEach(q -> q.forEach(s -> {
            try { s.close(); } catch (Exception ignored) {}
        }));
        pool.clear();
    }

    // ── Receiver: accept loop ─────────────────────────────────────────────────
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

    // ── Receiver: handle incoming migration data ──────────────────────────────
    private void handleIncoming(Socket conn) {
        try (conn) {
            conn.setSoTimeout(SOCKET_READ_TIMEOUT_MS);
            DataInputStream  in  = new DataInputStream(conn.getInputStream());
            DataOutputStream out = new DataOutputStream(conn.getOutputStream());

            // Read entire payload into buffer first so we can checksum it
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

            // Read entries into buffer
            Map<ByteString, byte[]> entries = new HashMap<>(numEntries);
            for (int i = 0; i < numEntries; i++) {
                int keyLen = in.readInt();
                buf.writeInt(keyLen);
                byte[] key = new byte[keyLen];
                in.readFully(key);
                buf.write(key);

                int valLen = in.readInt();
                buf.writeInt(valLen);
                byte[] val = new byte[valLen];
                in.readFully(val);
                buf.write(val);

                entries.put(ByteString.copyFrom(key), val);
            }
            buf.flush();

            // Verify checksum
            long receivedChecksum = in.readLong();
            CRC32 crc = new CRC32();
            crc.update(baos.toByteArray());
            long computedChecksum = crc.getValue();

            if (computedChecksum != receivedChecksum) {
                System.err.println("[Migration] Checksum mismatch for migrationId=" +
                        migrationId + ", dropping");
                return; // no ack — sender will detect via timeout/closed connection
            }

            long now = System.currentTimeMillis();

            // Evict stale cache entries
            processedMigrations.entrySet()
                    .removeIf(e -> now - e.getValue() > MIGRATION_CACHE_TTL_MS);

            // Dedup check
            if (processedMigrations.containsKey(migrationId)) {
                System.err.println("[Migration] Duplicate migrationId=" + migrationId +
                        ", resending ack without reinserting");
                out.writeByte(MSG_MIGRATION_ACK);
                out.writeLong(migrationId);
                out.flush();
                return;
            }

            // Insert into store
            kvStore.bulkPut(entries);
            processedMigrations.put(migrationId, now);

            System.err.println("[Migration] Received " + entries.size() +
                    " keys, migrationId=" + migrationId);

            // Send ack
            out.writeByte(MSG_MIGRATION_ACK);
            out.writeLong(migrationId);
            out.flush();

        } catch (Exception e) {
            System.err.println("[Migration] Receive failed: " + e.getMessage());
        }
    }

    // ── Sender: migrate keys to target node ───────────────────────────────────
    public void migrate(String targetAddr, Map<ByteString, byte[]> entries) {
        if (entries.isEmpty()) return;

        // Unique migration ID: sender port in upper 32 bits + random in lower 32 bits
        long migrationId = ((long) port << 32) |
                (ThreadLocalRandom.current().nextInt() & 0xFFFFFFFFL);

        System.err.println("[Migration] Sending " + entries.size() +
                " keys to " + targetAddr + ", migrationId=" + migrationId);

        Socket sock = null;
        try {
            // Build payload into buffer so we can checksum it
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream      buf  = new DataOutputStream(baos);

            buf.writeByte(MSG_MIGRATION_DATA);
            buf.writeLong(migrationId);
            buf.writeInt(entries.size());

            for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
                byte[] key = entry.getKey().toByteArray();
                byte[] val = entry.getValue();
                buf.writeInt(key.length);
                buf.write(key);
                buf.writeInt(val.length);
                buf.write(val);
            }
            buf.flush();

            byte[] payload = baos.toByteArray();

            // Compute CRC32 over payload
            CRC32 crc = new CRC32();
            crc.update(payload);
            long checksum = crc.getValue();

            // Send payload + checksum
            sock = borrowConnection(targetAddr);
            DataOutputStream sockOut = new DataOutputStream(sock.getOutputStream());
            sockOut.write(payload);
            sockOut.writeLong(checksum);
            sockOut.flush();

            // Wait for ack
            sock.setSoTimeout(SOCKET_READ_TIMEOUT_MS);
            DataInputStream sockIn  = new DataInputStream(sock.getInputStream());
            byte ackType  = sockIn.readByte();
            long ackedId  = sockIn.readLong();

            if (ackType == MSG_MIGRATION_ACK && ackedId == migrationId) {
                System.err.println("[Migration] ACK received from " + targetAddr +
                        ", migrationId=" + migrationId);
                returnConnection(targetAddr, sock);
                sock = null; // prevent closing in finally
                kvStore.removeKeys(entries.keySet());
            } else {
                System.err.println("[Migration] Bad ack from " + targetAddr +
                        ", keys NOT deleted");
            }

        } catch (Exception e) {
            System.err.println("[Migration] Failed to " + targetAddr +
                    ": " + e.getMessage() + ", keys NOT deleted");
        } finally {
            closeQuietly(sock);
        }
    }

    // ── Connection pool ───────────────────────────────────────────────────────
    private Socket borrowConnection(String addr) throws IOException {
        ArrayBlockingQueue<Socket> q = pool.computeIfAbsent(
                addr, k -> new ArrayBlockingQueue<>(MAX_POOL_SIZE));

        // Try to reuse existing healthy connection
        Socket sock = q.poll();
        while (sock != null) {
            if (!sock.isClosed() && sock.isConnected()) {
                return sock;
            }
            closeQuietly(sock);
            sock = q.poll();
        }

        // Create new connection
        String[]    parts      = addr.split(":");
        InetAddress ip         = InetAddress.getByName(parts[0]);
        int         targetPort = Integer.parseInt(parts[1]) + MIGRATION_PORT_OFFSET;
        Socket      newSock    = new Socket();
        newSock.connect(new InetSocketAddress(ip, targetPort), CONNECTION_TIMEOUT_MS);
        return newSock;
    }

    private void returnConnection(String addr, Socket sock) {
        if (sock == null || sock.isClosed()) return;
        ArrayBlockingQueue<Socket> q = pool.get(addr);
        if (q == null || !q.offer(sock)) {
            closeQuietly(sock);
        }
    }

    private void closeQuietly(Socket sock) {
        if (sock != null) try { sock.close(); } catch (Exception ignored) {}
    }
}