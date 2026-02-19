import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;

import java.net.*;
import java.nio.ByteBuffer;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.*;

/**
 * Targeted diagnostic test:
 * Test 1: Single thread PUT then GET - does forwarding work correctly?
 * Test 2: Find which node owns which key - is routing consistent?
 * Test 3: Reproduce ERROR_INTERNAL_FAILURE - is it out of space or TCP failure?
 * Test 4: Check if WIPEOUT actually clears all nodes
 */
public class TestDiagnose {

    static final int TIMEOUT_MS = 3000;
    static final String[] NODES = {
            "localhost:5000",
            "localhost:5001",
            "localhost:5002"
    };

    public static void main(String[] args) throws Exception {
        System.out.println("========================================");
        System.out.println("=== DIAGNOSTIC TEST SUITE ===");
        System.out.println("========================================\n");

        // Wipeout all nodes first
        System.out.println("--- Wiping all nodes ---");
        for (String node : NODES) {
            String[] parts = node.split(":");
            doWipeout(parts[0], Integer.parseInt(parts[1]));
        }
        Thread.sleep(1000);

        test1_SingleThreadForwarding();
        Thread.sleep(500);

        test2_RoutingConsistency();
        Thread.sleep(500);

        test3_WhatCausesInternalFailure();
        Thread.sleep(500);

        test4_WipeoutEffectiveness();
    }

    // ================================================================
    // TEST 1: Single thread - PUT on node0, GET on node0
    // If key routes to node1/2, does forwarding work?
    // ================================================================
    static void test1_SingleThreadForwarding() throws Exception {
        System.out.println("========================================");
        System.out.println("TEST 1: Single Thread Forwarding");
        System.out.println("PUT key -> GET same key, all via node 0");
        System.out.println("========================================");

        DatagramSocket socket = new DatagramSocket();
        socket.setSoTimeout(TIMEOUT_MS);

        int passed = 0, failed = 0;

        for (int i = 0; i < 100; i++) {
            String keyStr = "test1-key-" + i;
            byte[] key = keyStr.getBytes();
            int value = i * 1000 + 42;

            // PUT via node 0
            int putErr = doPut(socket, "localhost", 5000, key, value);
            if (putErr != 0) {
                System.err.println("  [FAIL] PUT failed for key=" + keyStr +
                        " errCode=" + putErr);
                failed++;
                continue;
            }

            // GET via node 0 (same node - it will forward if needed)
            int[] getResult = doGet(socket, "localhost", 5000, key);
            if (getResult[0] != 0) {
                System.err.println("  [FAIL] GET failed for key=" + keyStr +
                        " errCode=" + getResult[0]);
                failed++;
                continue;
            }

            if (getResult[1] != value) {
                System.err.println("  [MISMATCH] key=" + keyStr +
                        " PUT=" + value + " GET=" + getResult[1]);
                failed++;
            } else {
                passed++;
            }
        }

        System.out.println("Result: " + passed + "/100 passed, " + failed + " failed");
        System.out.println(failed == 0 ? "  ✓ PASSED\n" : "  ✗ FAILED\n");

        socket.close();
    }

    // ================================================================
    // TEST 2: Check if routing is consistent
    // Same key should always go to same node
    // ================================================================
    static void test2_RoutingConsistency() throws Exception {
        System.out.println("========================================");
        System.out.println("TEST 2: Routing Consistency");
        System.out.println("PUT via node0, GET via node1 - should still find key");
        System.out.println("========================================");

        DatagramSocket socket = new DatagramSocket();
        socket.setSoTimeout(TIMEOUT_MS);

        int passed = 0, failed = 0;

        // Wipe first
        for (String node : NODES) {
            String[] parts = node.split(":");
            doWipeout(parts[0], Integer.parseInt(parts[1]));
        }
        Thread.sleep(500);

        for (int i = 0; i < 50; i++) {
            String keyStr = "test2-key-" + i;
            byte[] key = keyStr.getBytes();
            int value = i * 777 + 13;

            // PUT via node 0
            int putErr = doPut(socket, "localhost", 5000, key, value);
            if (putErr != 0) {
                System.err.println("  [FAIL] PUT via node0 failed key=" + keyStr + " err=" + putErr);
                failed++;
                continue;
            }

            // GET via node 1 (different entry point)
            int[] getResult1 = doGet(socket, "localhost", 5001, key);
            if (getResult1[0] != 0 || getResult1[1] != value) {
                System.err.println("  [FAIL via node1] key=" + keyStr +
                        " expected=" + value +
                        " got err=" + getResult1[0] + " val=" + getResult1[1]);
                failed++;
                continue;
            }

            // GET via node 2 (another entry point)
            int[] getResult2 = doGet(socket, "localhost", 5002, key);
            if (getResult2[0] != 0 || getResult2[1] != value) {
                System.err.println("  [FAIL via node2] key=" + keyStr +
                        " expected=" + value +
                        " got err=" + getResult2[0] + " val=" + getResult2[1]);
                failed++;
                continue;
            }

            passed++;
        }

        System.out.println("Result: " + passed + "/50 passed, " + failed + " failed");
        System.out.println(failed == 0 ? "  ✓ PASSED\n" : "  ✗ FAILED\n");

        socket.close();
    }

    // ================================================================
    // TEST 3: What causes ERROR_INTERNAL_FAILURE?
    // Gradually fill memory and check when it starts failing
    // ================================================================
    static void test3_WhatCausesInternalFailure() throws Exception {
        System.out.println("========================================");
        System.out.println("TEST 3: What causes ERROR_INTERNAL_FAILURE?");
        System.out.println("Filling memory gradually, checking error codes");
        System.out.println("========================================");

        DatagramSocket socket = new DatagramSocket();
        socket.setSoTimeout(TIMEOUT_MS);

        // Wipe first
        for (String node : NODES) {
            String[] parts = node.split(":");
            doWipeout(parts[0], Integer.parseInt(parts[1]));
        }
        Thread.sleep(500);

        // Large value to fill memory faster
        byte[] largeValue = new byte[10000];
        Arrays.fill(largeValue, (byte) 0xAB);

        int outOfSpace = 0, internalFailure = 0, success = 0;
        int firstFailAt = -1;
        String firstFailType = null;

        for (int i = 0; i < 10000; i++) {
            String keyStr = "fill-key-" + i;
            byte[] key = keyStr.getBytes();

            KVRequest req = KVRequest.newBuilder()
                    .setCommand(0x01)
                    .setKey(ByteString.copyFrom(key))
                    .setValue(ByteString.copyFrom(largeValue))
                    .build();

            byte[] resp = sendAndReceive(socket, "localhost", 5000, req.toByteArray());
            if (resp == null) {
                System.err.println("  Timeout at i=" + i);
                break;
            }

            KVResponse kvResp = KVResponse.parseFrom(resp);
            int errCode = kvResp.getErrCode();

            if (errCode == 0) {
                success++;
            } else if (errCode == 0x02) {
                outOfSpace++;
                if (firstFailAt == -1) {
                    firstFailAt = i;
                    firstFailType = "OUT_OF_SPACE (0x02)";
                }
                break; // Stop when we hit out of space
            } else if (errCode == 0x04) {
                internalFailure++;
                if (firstFailAt == -1) {
                    firstFailAt = i;
                    firstFailType = "INTERNAL_FAILURE (0x04)";
                }
                System.err.println("  Got INTERNAL_FAILURE at i=" + i +
                        " (unexpected - should be OUT_OF_SPACE when memory full)");
                break;
            }
        }

        System.out.println("  Successful PUTs: " + success);
        System.out.println("  First failure at: " + firstFailAt + " -> " + firstFailType);
        System.out.println("  Out of Space count: " + outOfSpace);
        System.out.println("  Internal Failure count: " + internalFailure);

        if (internalFailure == 0) {
            System.out.println("  ✓ Memory fills correctly with OUT_OF_SPACE\n");
        } else {
            System.out.println("  ✗ Got INTERNAL_FAILURE before OUT_OF_SPACE - TCP forwarding issue!\n");
        }

        socket.close();
    }

    // ================================================================
    // TEST 4: Simulate exactly what eval client does
    // Two threads, each doing PUT then GET in a loop
    // Print EXACTLY when and why it fails
    // ================================================================
    static void test4_WipeoutEffectiveness() throws Exception {
        System.out.println("========================================");
        System.out.println("TEST 4: Simulate Eval Client (2 threads)");
        System.out.println("Each thread does PUT->GET in a loop");
        System.out.println("Stops and prints details on first failure");
        System.out.println("========================================");

        AtomicBoolean failed = new AtomicBoolean(false);
        AtomicInteger loopCount = new AtomicInteger(0);
        AtomicReference<String> failureReason = new AtomicReference<>("");

        // Wipe first
        DatagramSocket wipeSocket = new DatagramSocket();
        wipeSocket.setSoTimeout(TIMEOUT_MS);
        for (String node : NODES) {
            String[] parts = node.split(":");
            doWipeout(parts[0], Integer.parseInt(parts[1]));
        }
        wipeSocket.close();
        Thread.sleep(500);

        ExecutorService exec = Executors.newFixedThreadPool(2);

        for (int t = 0; t < 2; t++) {
            final int threadId = t;
            // Each thread sends to a DIFFERENT node (like eval client)
            final int port = 5000 + threadId;

            exec.submit(() -> {
                try {
                    DatagramSocket socket = new DatagramSocket();
                    socket.setSoTimeout(TIMEOUT_MS);

                    int myLoops = 0;

                    while (!failed.get() && myLoops < 50000) {
                        myLoops++;
                        loopCount.incrementAndGet();

                        // Generate unique key per thread per loop
                        String keyStr = "eval-t" + threadId + "-loop" + myLoops;
                        byte[] key = keyStr.getBytes();
                        int value = ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE);
                        byte[] valueBytes = ByteBuffer.allocate(4).putInt(value).array();

                        // PUT
                        int putErr = doPut(socket, "localhost", port, key, value);

                        if (putErr == 0x04) {
                            // Internal failure on PUT - is it TCP or memory?
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": PUT returned INTERNAL_FAILURE (0x04)" +
                                    " key=" + keyStr);
                            failed.set(true);
                            break;
                        } else if (putErr == 0x02) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": PUT returned OUT_OF_SPACE (0x02)");
                            failed.set(true);
                            break;
                        } else if (putErr != 0) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": PUT returned unexpected err=" + putErr);
                            failed.set(true);
                            break;
                        }

                        // GET
                        int[] getResult = doGet(socket, "localhost", port, key);

                        if (getResult[0] == 0x04) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": GET returned INTERNAL_FAILURE (0x04)" +
                                    " key=" + keyStr);
                            failed.set(true);
                            break;
                        } else if (getResult[0] == 0x01) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": GET returned NOT_FOUND after successful PUT" +
                                    " key=" + keyStr);
                            failed.set(true);
                            break;
                        } else if (getResult[0] != 0) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": GET returned err=" + getResult[0]);
                            failed.set(true);
                            break;
                        } else if (getResult[1] != value) {
                            failureReason.set("Thread " + threadId +
                                    " loop " + myLoops +
                                    ": GET VALUE MISMATCH" +
                                    " PUT=" + value + " GET=" + getResult[1] +
                                    " key=" + keyStr);
                            failed.set(true);
                            break;
                        }
                    }

                    socket.close();
                } catch (Exception e) {
                    failureReason.set("Thread " + threadId + " exception: " + e.getMessage());
                    failed.set(true);
                }
            });
        }

        exec.shutdown();
        exec.awaitTermination(120, TimeUnit.SECONDS);

        System.out.println("Total loops completed: " + loopCount.get());
        if (failed.get()) {
            System.out.println("  ✗ FAILED at loop " + loopCount.get());
            System.out.println("  REASON: " + failureReason.get());
        } else {
            System.out.println("  ✓ PASSED - 50000 loops without failure");
        }
    }

    // ================================================================
    // Helper methods
    // ================================================================

    static int doPut(DatagramSocket socket, String host, int port, byte[] key, int value) {
        try {
            byte[] valueBytes = ByteBuffer.allocate(4).putInt(value).array();
            KVRequest req = KVRequest.newBuilder()
                    .setCommand(0x01)
                    .setKey(ByteString.copyFrom(key))
                    .setValue(ByteString.copyFrom(valueBytes))
                    .build();

            byte[] resp = sendAndReceive(socket, host, port, req.toByteArray());
            if (resp == null) return -1;

            KVResponse kvResp = KVResponse.parseFrom(resp);
            return kvResp.getErrCode();
        } catch (Exception e) {
            return -1;
        }
    }

    static int[] doGet(DatagramSocket socket, String host, int port, byte[] key) {
        try {
            KVRequest req = KVRequest.newBuilder()
                    .setCommand(0x02)
                    .setKey(ByteString.copyFrom(key))
                    .build();

            byte[] resp = sendAndReceive(socket, host, port, req.toByteArray());
            if (resp == null) return new int[]{-1, -1};

            KVResponse kvResp = KVResponse.parseFrom(resp);
            if (kvResp.getErrCode() == 0 && kvResp.getValue().size() >= 4) {
                int val = ByteBuffer.wrap(kvResp.getValue().toByteArray()).getInt();
                return new int[]{0, val};
            }
            return new int[]{kvResp.getErrCode(), -1};
        } catch (Exception e) {
            return new int[]{-1, -1};
        }
    }

    static void doWipeout(String host, int port) {
        try {
            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(2000);
            KVRequest req = KVRequest.newBuilder().setCommand(0x05).build();
            sendAndReceive(socket, host, port, req.toByteArray());
            socket.close();
            System.out.println("  Wiped " + host + ":" + port);
        } catch (Exception e) {
            System.err.println("  Wipeout failed for " + host + ":" + port);
        }
    }

    static byte[] sendAndReceive(DatagramSocket socket, String host, int port, byte[] payload) {
        try {
            byte[] messageId = new byte[16];
            ThreadLocalRandom.current().nextBytes(messageId);

            long checksum = getChecksum(messageId, payload);

            Msg msg = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId))
                    .setPayload(ByteString.copyFrom(payload))
                    .setCheckSum(checksum)
                    .build();

            byte[] msgBytes = msg.toByteArray();
            InetAddress address = InetAddress.getByName(host);
            DatagramPacket packet = new DatagramPacket(msgBytes, msgBytes.length, address, port);
            socket.send(packet);

            byte[] buf = new byte[16000];
            DatagramPacket resp = new DatagramPacket(buf, buf.length);
            socket.receive(resp);

            byte[] data = new byte[resp.getLength()];
            System.arraycopy(resp.getData(), 0, data, 0, resp.getLength());

            Msg respMsg = Msg.parseFrom(data);
            return respMsg.getPayload().toByteArray();

        } catch (SocketTimeoutException e) {
            return null;
        } catch (Exception e) {
            return null;
        }
    }

    static long getChecksum(byte[] messageId, byte[] payload) {
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(messageId);
        crc.update(payload);
        return crc.getValue();
    }
}