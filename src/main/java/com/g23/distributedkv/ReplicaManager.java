package com.g23.distributedkv;

import com.google.protobuf.ByteString;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.DatagramChannel;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Event-driven UDP replication for RF=4.
 *
 * Policy:
 *  - Send one packet to all backups immediately.
 *  - Send one second packet after 80ms (+small jitter) to improve delivery.
 *  - Fire callback immediately; writes never block on replica ACKs.
 */
public class ReplicaManager {

    public static final int REPLICA_PORT_OFFSET = 4000;
    private static final byte MSG_REPLICA_WRITE = (byte) 0xFE;

    private static final int IMMEDIATE_SEND_ROUNDS = 3;

    private static final int NUM_RECEIVERS = 4;
    private static final int NUM_SEND_SOCKETS = 4;
    private static final int SOCKET_BUF_SIZE = 4 * 1024 * 1024;

    private final int port;
    private final KVStore store;

    private final AtomicLong repIdGen = new AtomicLong(0);
    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
    private final AtomicInteger sendRobin = new AtomicInteger(0);
    private final ConcurrentHashMap<String, InetSocketAddress> resolvedBackups = new ConcurrentHashMap<>();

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

    private final AtomicLong totalReplicaCalls = new AtomicLong(0);
    private final AtomicLong backupWriteCount = new AtomicLong(0);
    private final AtomicLong backupWriteNanos = new AtomicLong(0);

    public ReplicaManager(int port, KVStore store) throws java.io.IOException {
        this.port = port;
        this.store = store;
        for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
            sendSockets[i] = new DatagramSocket();
            sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
        }
    }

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
        for (DatagramSocket s : sendSockets) {
            if (s != null) s.close();
        }
    }

    private void receiveLoop() {
        try {
            DatagramChannel channel = DatagramChannel.open();
            channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
            channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
            channel.bind(new InetSocketAddress(port + REPLICA_PORT_OFFSET));
            DatagramSocket recvSocket = channel.socket();

            byte[][] bufs = {new byte[16384], new byte[16384]};
            int bufIdx = 0;
            DatagramPacket packet = new DatagramPacket(bufs[bufIdx], bufs[bufIdx].length);

            while (running) {
                try {
                    recvSocket.receive(packet);
                    int len = packet.getLength();
                    if (len < 1) continue;

                    byte[] buf = bufs[bufIdx];
                    byte msgType = buf[0];
                    if (msgType != MSG_REPLICA_WRITE) continue;

                    bufIdx = 1 - bufIdx;
                    packet.setData(bufs[bufIdx], 0, bufs[bufIdx].length);
                    handleWrite(buf, len);
                } catch (Exception ignored) {
                }
            }
        } catch (Exception e) {
            if (running) {
                System.err.println("[ReplicaManager] Receiver error: " + e.getMessage());
            }
        }
    }

    private void handleWrite(byte[] buf, int len) {
        try {
            long t0 = System.nanoTime();

            if (len < 18) return;
            byte command = buf[13];
            int keyLen = readInt(buf, 14);
            if (len < 18 + keyLen) return;

            ByteString key = ByteString.copyFrom(buf, 18, keyLen);
            int offset = 18 + keyLen;

            if (command == 0x01) {
                if (len < offset + 4) return;
                int valLen = readInt(buf, offset);
                offset += 4;
                if (len < offset + valLen) return;
                byte[] val = new byte[valLen];
                System.arraycopy(buf, offset, val, 0, valLen);
                store.replicaPut(key, val);
            } else if (command == 0x03) {
                store.replicaDelete(key);
            }

            long count = backupWriteCount.incrementAndGet();
            backupWriteNanos.addAndGet(System.nanoTime() - t0);
            if (count % 5000 == 0) {
                System.err.println("[BackupWrite] avg=" + (backupWriteNanos.get() / count / 1000) + "us count=" + count);
            }
        } catch (Exception e) {
            System.err.println("[ReplicaManager] Write parse error: " + e.getMessage());
        }
    }

    public void replicateAsync(byte command, byte[] key, byte[] storedValue,
                               List<String> backups, Consumer<Boolean> onComplete) {
        if (backups.isEmpty()) {
            onComplete.accept(true);
            return;
        }

        long calls = totalReplicaCalls.incrementAndGet();
        long repId = repIdGen.incrementAndGet();

        byte[] packet = buildReplicaPacket(repId, command, key, storedValue);
        if (packet == null) {
            onComplete.accept(false);
            return;
        }

        InetSocketAddress[] resolved = new InetSocketAddress[backups.size()];
        for (int i = 0; i < backups.size(); i++) {
            resolved[i] = resolveBackup(backups.get(i));
        }

        // Return to client path immediately; replication runs fully in background.
        onComplete.accept(true);
        scheduler.execute(() -> {
            for (int round = 0; round < IMMEDIATE_SEND_ROUNDS; round++) {
                for (InetSocketAddress dst : resolved) {
                    sendOne(packet, dst);
                }
            }
        });

        if (calls % 10000 == 0) {
            System.err.printf("[ReplicaStats] calls=%d mode=immediate-rounds rounds=%d%n",
                    calls, IMMEDIATE_SEND_ROUNDS);
        }
    }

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

    private byte[] buildReplicaPacket(long repId, byte command,
                                      byte[] key, byte[] storedValue) {
        try {
            int size = 1 + 8 + 4 + 1 + 4 + key.length
                    + (command == 0x01 && storedValue != null ? 4 + storedValue.length : 0);

            byte[] buf = new byte[size];
            int i = 0;
            buf[i++] = MSG_REPLICA_WRITE;
            writeLong(buf, i, repId);
            i += 8;
            writeInt(buf, i, port + REPLICA_PORT_OFFSET);
            i += 4;
            buf[i++] = command;
            writeInt(buf, i, key.length);
            i += 4;
            System.arraycopy(key, 0, buf, i, key.length);
            i += key.length;

            if (command == 0x01 && storedValue != null) {
                writeInt(buf, i, storedValue.length);
                i += 4;
                System.arraycopy(storedValue, 0, buf, i, storedValue.length);
            }
            return buf;
        } catch (Exception e) {
            System.err.println("[ReplicaManager] Build packet error: " + e.getMessage());
            return null;
        }
    }

    private static int readInt(byte[] b, int i) {
        return ((b[i] & 0xff) << 24) | ((b[i + 1] & 0xff) << 16)
                | ((b[i + 2] & 0xff) << 8) | (b[i + 3] & 0xff);
    }

    private static void writeLong(byte[] b, int i, long v) {
        b[i] = (byte) (v >> 56);
        b[i + 1] = (byte) (v >> 48);
        b[i + 2] = (byte) (v >> 40);
        b[i + 3] = (byte) (v >> 32);
        b[i + 4] = (byte) (v >> 24);
        b[i + 5] = (byte) (v >> 16);
        b[i + 6] = (byte) (v >> 8);
        b[i + 7] = (byte) v;
    }

    private static void writeInt(byte[] b, int i, int v) {
        b[i] = (byte) (v >> 24);
        b[i + 1] = (byte) (v >> 16);
        b[i + 2] = (byte) (v >> 8);
        b[i + 3] = (byte) v;
    }
}
