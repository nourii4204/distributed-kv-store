

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;
import com.g7235289934.CPEN431.A7.Utils;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

public class Load128Test {

    private static final String SERVER_HOST = "localhost";
    private static final int SERVER_PORT = 5000;
    private static final int NUM_CLIENTS = 128;
    private static final int REQUESTS_PER_CLIENT = 100;

    private static final AtomicInteger successCount = new AtomicInteger(0);
    private static final AtomicInteger failCount = new AtomicInteger(0);
    private static final AtomicInteger mismatchCount = new AtomicInteger(0);
    private static final AtomicInteger deserializeErrorCount = new AtomicInteger(0);

    // Track what each key SHOULD have
    private static final ConcurrentHashMap<String, Byte> expectedValues = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        System.out.println("Starting 128 client load test...");
        System.out.println("Each client will do " + REQUESTS_PER_CLIENT + " PUT->GET cycles");

        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(NUM_CLIENTS);

        // Spawn 128 client threads
        for (int i = 0; i < NUM_CLIENTS; i++) {
            final int clientId = i;
            new Thread(() -> runClient(clientId, startLatch, doneLatch)).start();
        }

        System.out.println("All threads ready, starting test...");
        Thread.sleep(1000);
        startLatch.countDown(); // Start all clients at once

        doneLatch.await(); // Wait for all to finish

        System.out.println("\n===== TEST RESULTS =====");
        System.out.println("Total requests: " + (NUM_CLIENTS * REQUESTS_PER_CLIENT * 2));
        System.out.println("Successes: " + successCount.get());
        System.out.println("Failures: " + failCount.get());
        System.out.println("Mismatches (GET != PUT): " + mismatchCount.get());
        System.out.println("Deserialize errors: " + deserializeErrorCount.get());
        System.out.println("========================");

        if (mismatchCount.get() > 0) {
            System.out.println("\n❌ TEST FAILED - Found value mismatches!");
        } else {
            System.out.println("\n✅ TEST PASSED - All values matched!");
        }
    }

    private static void runClient(int clientId, CountDownLatch startLatch, CountDownLatch doneLatch) {
        try {
            startLatch.await(); // Wait for start signal

            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(5000); // 5 second timeout
            Random random = new Random(clientId); // Deterministic per client

            for (int i = 0; i < REQUESTS_PER_CLIENT; i++) {
                String key = "client" + clientId + "_key" + i;
                byte putValue = (byte) random.nextInt(256); // Random byte value

                // Store expected value
                expectedValues.put(key, putValue);

                try {
                    // 1. PUT
                    boolean putSuccess = sendPut(socket, key, putValue);
                    if (!putSuccess) {
                        failCount.incrementAndGet();
                        continue;
                    }

                    // 2. GET
                    Byte getValue = sendGet(socket, key);
                    if (getValue == null) {
                        failCount.incrementAndGet();
                        continue;
                    }

                    // 3. Compare
                    if (getValue.byteValue() != putValue) {
                        System.err.println("[Client " + clientId + "] MISMATCH! Key: " + key +
                                ", PUT: " + putValue + ", GET: " + getValue);
                        mismatchCount.incrementAndGet();
                    } else {
                        successCount.incrementAndGet();
                    }

                } catch (Exception e) {
                    System.err.println("[Client " + clientId + "] Error: " + e.getMessage());
                    failCount.incrementAndGet();
                }
            }

            socket.close();

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            doneLatch.countDown();
        }
    }

    private static boolean sendPut(DatagramSocket socket, String key, byte value) throws Exception {
        // Build PUT request
        KVRequest putRequest = KVRequest.newBuilder()
                .setCommand(0x01) // PUT
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFrom(new byte[]{value}))
                .build();

        byte[] requestPayload = putRequest.toByteArray();
        byte[] messageId = generateMessageId();

        // Wrap in protocol message
        long checksum = Utils.getChecksum(messageId, requestPayload);
        Msg msg = Msg.newBuilder()
                .setMessageID(ByteString.copyFrom(messageId))
                .setPayload(ByteString.copyFrom(requestPayload))
                .setCheckSum(checksum)
                .build();

        // Send
        byte[] msgBytes = msg.toByteArray();
        DatagramPacket sendPacket = new DatagramPacket(
                msgBytes, msgBytes.length,
                InetAddress.getByName(SERVER_HOST), SERVER_PORT
        );
        socket.send(sendPacket);

        // Receive response
        byte[] recvBuffer = new byte[16000];
        DatagramPacket recvPacket = new DatagramPacket(recvBuffer, recvBuffer.length);
        socket.receive(recvPacket);

        // Copy response data
        byte[] responseData = new byte[recvPacket.getLength()];
        System.arraycopy(recvPacket.getData(), 0, responseData, 0, recvPacket.getLength());

        // Parse response
        Msg responseMsg = Msg.parseFrom(responseData);
        KVResponse response = KVResponse.parseFrom(responseMsg.getPayload());

        return response.getErrCode() == 0;
    }

    private static Byte sendGet(DatagramSocket socket, String key) throws Exception {
        // Build GET request
        KVRequest getRequest = KVRequest.newBuilder()
                .setCommand(0x02) // GET
                .setKey(ByteString.copyFromUtf8(key))
                .build();

        byte[] requestPayload = getRequest.toByteArray();
        byte[] messageId = generateMessageId();

        // Wrap in protocol message
        long checksum = Utils.getChecksum(messageId, requestPayload);
        Msg msg = Msg.newBuilder()
                .setMessageID(ByteString.copyFrom(messageId))
                .setPayload(ByteString.copyFrom(requestPayload))
                .setCheckSum(checksum)
                .build();

        // Send
        byte[] msgBytes = msg.toByteArray();
        DatagramPacket sendPacket = new DatagramPacket(
                msgBytes, msgBytes.length,
                InetAddress.getByName(SERVER_HOST), SERVER_PORT
        );
        socket.send(sendPacket);

        // Receive response
        byte[] recvBuffer = new byte[16000];
        DatagramPacket recvPacket = new DatagramPacket(recvBuffer, recvBuffer.length);

        try {
            socket.receive(recvPacket);
        } catch (Exception e) {
            System.err.println("[GET] Timeout for key: " + key);
            return null;
        }

        // Copy response data
        byte[] responseData = new byte[recvPacket.getLength()];
        System.arraycopy(recvPacket.getData(), 0, responseData, 0, recvPacket.getLength());

        // Parse response
        try {
            Msg responseMsg = Msg.parseFrom(responseData);
            KVResponse response = KVResponse.parseFrom(responseMsg.getPayload());

            if (response.getErrCode() != 0) {
                System.err.println("[GET] Error code: " + response.getErrCode() + " for key: " + key);
                return null;
            }

            if (!response.hasValue()) {
                System.err.println("[GET] No value in response for key: " + key);
                return null;
            }

            byte[] valueBytes = response.getValue().toByteArray();
            if (valueBytes.length == 0) {
                System.err.println("[GET] Empty value for key: " + key);
                return null;
            }

            return valueBytes[0];

        } catch (Exception e) {
            System.err.println("[GET] Failed to deserialize response for key: " + key + " - " + e.getMessage());
            deserializeErrorCount.incrementAndGet();
            return null;
        }
    }

    private static byte[] generateMessageId() {
        byte[] id = new byte[16];
        new Random().nextBytes(id);
        return id;
    }
}