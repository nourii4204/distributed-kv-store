package com.s22834618.CPEN431.A7;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;

// Ai was used to write this class
public class RequestReplyHandler {
    private final DatagramSocket socket;
    private final RequestCache cache;
    private final KVStore store;
    private final ConsistentHashRing hashRing;
    private  boolean running;



    public RequestReplyHandler(DatagramSocket socket, RequestCache cache, KVStore store,
                               ConsistentHashRing hashRing) {
        this.socket = socket;
        this.cache = cache;
        this.store = store;
        this.hashRing = hashRing;
        this.running = true;// NEW: Store hash ring

    }

    /**
     * Single-threaded main loop
     */
    public void start() {

        while (running) {
            try {
                // 1. Receive packet
                byte[] receiveBuffer = new byte[16000];
                DatagramPacket packet = new DatagramPacket(receiveBuffer, receiveBuffer.length);
                socket.receive(packet);

                // 2. Copy data
                byte[] packetData = new byte[packet.getLength()];
                System.arraycopy(packet.getData(), 0, packetData, 0, packet.getLength());

                InetAddress clientAddress = packet.getAddress();
                int clientPort = packet.getPort();

                // 3. Handle request
                handleRequest(packetData, clientAddress, clientPort);

            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    private void handleRequest(byte[] packetData, InetAddress clientAddress, int clientPort) {
        try {
            Msg request = Msg.parseFrom(packetData);
            if (request == null) return;


            ByteString messageBS = request.getMessageID();
            ByteString payloadBS = request.getPayload();

            // Convert payload to byte[] for processing
            byte[] appPayload = payloadBS.toByteArray();
            byte[] messageId = messageBS.toByteArray();

            // Verify checksum
            long calculatedChecksum = Utils.getChecksum(messageId, appPayload);
            if (request.getCheckSum() != calculatedChecksum) {
                return;
            }

            // Check cache with ByteString directly
            byte[] cached = cache.get(messageBS);
            if (cached != null) {
                byte[] protocolResponse = buildProtocolResponse(messageId, cached);
                sendResponse(protocolResponse, clientAddress, clientPort);
                return;
            }

            // Check overload
            if (cache.isOverloaded()) {
                handleOverloadResponse(request, clientAddress, clientPort);
                return;
            }

            // Process request
            byte[] appResponse = store.processRequest(appPayload);

            // Check error code from raw bytes without parsing
// Protobuf encodes errCode as field 1, varint
// ERROR_INTERNAL_FAILURE (0x04) encodes as bytes [0x08, 0x04]
            boolean isInternalFailure = appResponse.length == 2 &&
                    appResponse[0] == 0x08 &&
                    appResponse[1] == 0x04;

            if (!isInternalFailure && appResponse.length < 200) {
                cache.put(messageBS, appResponse);
            }


            byte[] protocolResponse = buildProtocolResponse(messageId, appResponse);

            sendResponse(protocolResponse, clientAddress, clientPort);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }


    private void handleOverloadResponse(Msg request, InetAddress clientAddress, int clientPort) {
        try {
            ByteString messageIdBS = request.getMessageID();

            KeyValueResponse.KVResponse errorResponse = KeyValueResponse.KVResponse.newBuilder()
                    .setErrCode(0x03)
                    .setOverloadWaitTime(100)
                    .build();

            byte[] appPayload = errorResponse.toByteArray();
            long checksum = Utils.getChecksum(messageIdBS.toByteArray(), appPayload);

            Msg response = Msg.newBuilder()
                    .setMessageID(messageIdBS)
                    .setPayload(ByteString.copyFrom(appPayload))
                    .setCheckSum(checksum)
                    .build();

            sendResponse(response.toByteArray(), clientAddress, clientPort);

        } catch (Exception e) {
            // Drop
        }
    }

    private byte[] buildProtocolResponse(byte[] messageId, byte[] appPayload) {
        long checksum = Utils.getChecksum(messageId, appPayload);

        Msg response = Msg.newBuilder()
                .setMessageID(ByteString.copyFrom(messageId))
                .setPayload(ByteString.copyFrom(appPayload))
                .setCheckSum(checksum)
                .build();

        return response.toByteArray();
    }

    private void sendResponse(byte[] response, InetAddress address, int port) {
        try {
            DatagramPacket responsePacket = new DatagramPacket(
                    response,
                    response.length,
                    address,
                    port
            );
            socket.send(responsePacket);

        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    public void stop(){
        this.running = false;
        socket.close();
    }

}
