package com.g7235289934.CPEN431.A7;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;

public class TestRouting {

    public static void main(String[] args) {
        System.out.println("=== Testing 20-Node Cluster Routing ===\n");

        try {
            // Give cluster time to start
            System.out.println("Waiting for cluster to be ready...");
            Thread.sleep(2000);

            // Test 1: Send to localhost:5000, see if it routes correctly
            testPutRequest("localhost", 5000, "test-key-1".getBytes(), "value-1".getBytes());

            Thread.sleep(500);

            // Test 2: Send GET for same key
            testGetRequest("localhost", 5000, "test-key-1".getBytes());

            Thread.sleep(500);

            // Test 3: Send multiple PUTs to see routing
            for (int i = 0; i < 10; i++) {
                String key = "key-" + i;
                String value = "value-" + i;
                testPutRequest("localhost", 5000, key.getBytes(), value.getBytes());
                Thread.sleep(100);
            }

            System.out.println("\n=== All tests completed ===");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void testPutRequest(String host, int port, byte[] key, byte[] value) {
        try {
            System.out.println("\n--- Testing PUT ---");
            System.out.println("Target: " + host + ":" + port);
            System.out.println("Key: " + new String(key));
            System.out.println("Value: " + new String(value));

            // Build KVRequest
            KVRequest kvRequest = KVRequest.newBuilder()
                    .setCommand(0x01)  // PUT
                    .setKey(ByteString.copyFrom(key))
                    .setValue(ByteString.copyFrom(value))
                    .build();

            byte[] kvRequestBytes = kvRequest.toByteArray();
            System.out.println("KVRequest size: " + kvRequestBytes.length + " bytes");

            // Build protocol message
            byte[] messageId = generateMessageId();
            long checksum = Utils.getChecksum(messageId, kvRequestBytes);

            Msg msg = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId))
                    .setPayload(ByteString.copyFrom(kvRequestBytes))
                    .setCheckSum(checksum)
                    .build();

            byte[] msgBytes = msg.toByteArray();
            System.out.println("Full message size: " + msgBytes.length + " bytes");

            // Send via UDP
            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(3000);  // 3 second timeout

            InetAddress address = InetAddress.getByName(host);
            DatagramPacket packet = new DatagramPacket(msgBytes, msgBytes.length, address, port);

            System.out.println("Sending UDP packet...");
            socket.send(packet);

            // Wait for response
            byte[] responseBuffer = new byte[16000];
            DatagramPacket responsePacket = new DatagramPacket(responseBuffer, responseBuffer.length);

            System.out.println("Waiting for response...");
            socket.receive(responsePacket);

            // Parse response
            byte[] responseData = new byte[responsePacket.getLength()];
            System.arraycopy(responsePacket.getData(), 0, responseData, 0, responsePacket.getLength());

            Msg responseMsg = Msg.parseFrom(responseData);
            KVResponse kvResponse = KVResponse.parseFrom(responseMsg.getPayload());

            System.out.println("Response received!");
            System.out.println("  Response size: " + responseData.length + " bytes");
            System.out.println("  ErrCode: 0x" + Integer.toHexString(kvResponse.getErrCode()));

            if (kvResponse.getErrCode() == 0) {
                System.out.println("  ✓ SUCCESS");
            } else {
                System.out.println("  ✗ FAILED with error code: 0x" + Integer.toHexString(kvResponse.getErrCode()));
            }

            socket.close();

        } catch (Exception e) {
            System.err.println("  ✗ EXCEPTION: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void testGetRequest(String host, int port, byte[] key) {
        try {
            System.out.println("\n--- Testing GET ---");
            System.out.println("Target: " + host + ":" + port);
            System.out.println("Key: " + new String(key));

            // Build KVRequest
            KVRequest kvRequest = KVRequest.newBuilder()
                    .setCommand(0x02)  // GET
                    .setKey(ByteString.copyFrom(key))
                    .build();

            byte[] kvRequestBytes = kvRequest.toByteArray();

            // Build protocol message
            byte[] messageId = generateMessageId();
            long checksum = Utils.getChecksum(messageId, kvRequestBytes);

            Msg msg = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId))
                    .setPayload(ByteString.copyFrom(kvRequestBytes))
                    .setCheckSum(checksum)
                    .build();

            byte[] msgBytes = msg.toByteArray();

            // Send via UDP
            DatagramSocket socket = new DatagramSocket();
            socket.setSoTimeout(3000);

            InetAddress address = InetAddress.getByName(host);
            DatagramPacket packet = new DatagramPacket(msgBytes, msgBytes.length, address, port);

            System.out.println("Sending UDP packet...");
            socket.send(packet);

            // Wait for response
            byte[] responseBuffer = new byte[16000];
            DatagramPacket responsePacket = new DatagramPacket(responseBuffer, responseBuffer.length);

            System.out.println("Waiting for response...");
            socket.receive(responsePacket);

            // Parse response
            byte[] responseData = new byte[responsePacket.getLength()];
            System.arraycopy(responsePacket.getData(), 0, responseData, 0, responsePacket.getLength());

            Msg responseMsg = Msg.parseFrom(responseData);
            KVResponse kvResponse = KVResponse.parseFrom(responseMsg.getPayload());

            System.out.println("Response received!");
            System.out.println("  ErrCode: 0x" + Integer.toHexString(kvResponse.getErrCode()));

            if (kvResponse.getErrCode() == 0) {
                System.out.println("  ✓ SUCCESS");
                if (kvResponse.hasValue()) {
                    System.out.println("  Value: " + kvResponse.getValue().toStringUtf8());
                }
            } else if (kvResponse.getErrCode() == 0x01) {
                System.out.println("  ✗ Key not found");
            } else {
                System.out.println("  ✗ FAILED with error code: 0x" + Integer.toHexString(kvResponse.getErrCode()));
            }

            socket.close();

        } catch (Exception e) {
            System.err.println("  ✗ EXCEPTION: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static byte[] generateMessageId() {
        byte[] messageId = new byte[32];
        for (int i = 0; i < 32; i++) {
            messageId[i] = (byte) (Math.random() * 256);
        }
        return messageId;
    }
}