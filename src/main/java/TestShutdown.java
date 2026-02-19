import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;

import java.net.*;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Test shutdown command locally
 */
public class TestShutdown {

    public static void main(String[] args) throws Exception {
        System.out.println("=== Shutdown Command Test ===\n");

        String[] nodes = {
                "localhost:5000",
                "localhost:5001",
                "localhost:5002"
        };

        // Test 1: Verify nodes are alive
        System.out.println("Test 1: Checking which nodes are alive...");
        for (String node : nodes) {
            String[] parts = node.split(":");
            boolean alive = isAlive(parts[0], Integer.parseInt(parts[1]));
            System.out.println("  " + node + ": " + (alive ? "ALIVE ✓" : "DOWN ✗"));
        }

        System.out.println("\nTest 2: Sending SHUTDOWN to first node...");
        String targetNode = nodes[0];
        String[] parts = targetNode.split(":");
        String host = parts[0];
        int port = Integer.parseInt(parts[1]);

        boolean shutdownSent = sendShutdown(host, port);
        System.out.println("  Shutdown command sent: " + (shutdownSent ? "SUCCESS" : "FAILED"));

        if (!shutdownSent) {
            System.err.println("  Could not send shutdown command!");
            return;
        }

        System.out.println("\nTest 3: Waiting 2 seconds for node to shut down...");
        Thread.sleep(2000);

        System.out.println("\nTest 4: Checking if node actually shut down...");
        for (int i = 0; i < 5; i++) {
            Thread.sleep(500);
            boolean alive = isAlive(host, port);
            System.out.println("  Check " + (i+1) + "/5: " + targetNode + " is " +
                    (alive ? "STILL ALIVE ✗" : "DOWN ✓"));
            if (!alive) {
                System.out.println("\n✓ SUCCESS: Node shut down correctly!");
                return;
            }
        }

        System.out.println("\n✗ FAILURE: Node is still alive after shutdown command!");
        System.out.println("\nDiagnostic info:");
        System.out.println("  1. Check node0.log for '[SHUTDOWN]' messages");
        System.out.println("  2. Run: ps aux | grep 5000 | grep java");
        System.out.println("  3. Check if process is still running");
        System.out.println("  4. Try manually: kill -9 <PID>");
    }

    static boolean sendShutdown(String host, int port) {
        try {
            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(2000);

            // Build SHUTDOWN request (command 0x04)
            KVRequest req = KVRequest.newBuilder()
                    .setCommand(0x04)
                    .build();

            byte[] payload = req.toByteArray();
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

            System.out.println("  Sending SHUTDOWN packet (" + msgBytes.length + " bytes)");
            socket.send(packet);

            // Wait for response
            byte[] buf = new byte[1000];
            DatagramPacket resp = new DatagramPacket(buf, buf.length);
            socket.receive(resp);

            byte[] data = new byte[resp.getLength()];
            System.arraycopy(resp.getData(), 0, data, 0, resp.getLength());

            Msg respMsg = Msg.parseFrom(data);
            KVResponse kvResp = KVResponse.parseFrom(respMsg.getPayload());

            System.out.println("  Received response: errCode=0x" +
                    Integer.toHexString(kvResp.getErrCode()));

            socket.close();
            return kvResp.getErrCode() == 0;

        } catch (Exception e) {
            System.err.println("  Exception sending shutdown: " + e.getMessage());
            return false;
        }
    }

    static boolean isAlive(String host, int port) {
        try {
            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(1000);

            // Build isAlive request (command 0x06)
            KVRequest req = KVRequest.newBuilder()
                    .setCommand(0x06)
                    .build();

            byte[] payload = req.toByteArray();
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

            byte[] buf = new byte[1000];
            DatagramPacket resp = new DatagramPacket(buf, buf.length);
            socket.receive(resp);

            socket.close();
            return true;  // If we got a response, it's alive

        } catch (SocketTimeoutException e) {
            return false;  // Timeout = node is down
        } catch (Exception e) {
            return false;  // Any error = assume down
        }
    }

    static long getChecksum(byte[] messageId, byte[] payload) {
        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(messageId);
        crc.update(payload);
        return crc.getValue();
    }
}