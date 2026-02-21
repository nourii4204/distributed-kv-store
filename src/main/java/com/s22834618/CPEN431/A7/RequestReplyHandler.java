package com.s22834618.CPEN431.A7;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

// Ai was used to write this class
public class RequestReplyHandler {
    private final DatagramSocket socket;
    private final RequestCache cache;
    private final KVStore store;
    private final ConsistentHashRing hashRing;
    private volatile boolean running;

    // Thread pool for handling requests (including forwarding)
    private final ExecutorService requestExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().factory()
    );
    private final Semaphore requestLimit = new Semaphore(16);

    public RequestReplyHandler(DatagramSocket socket, RequestCache cache, KVStore store,
                               ConsistentHashRing hashRing) {
        this.socket = socket;
        this.cache = cache;
        this.store = store;
        this.hashRing = hashRing;
        this.running = true;
    }

    /**
     * Main loop - only receives packets, spawns threads for handling
     */
    public void start() {
        while (running) {
            try {
                // 1. Receive packet
                byte[] receiveBuffer = new byte[16000];
                DatagramPacket packet = new DatagramPacket(receiveBuffer, receiveBuffer.length);
                socket.receive(packet);

                // 2. Copy data immediately
                byte[] packetData = new byte[packet.getLength()];
                System.arraycopy(packet.getData(), 0, packetData, 0, packet.getLength());

                InetAddress clientAddress = packet.getAddress();
                int clientPort = packet.getPort();

                // 3. Handle in thread pool (don't block receive loop!)
                requestExecutor.submit(() -> {
                    try {
                        requestLimit.acquire();
                        try {
                            handleRequest(packetData, clientAddress, clientPort);
                        } finally {
                            requestLimit.release();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

            } catch (IOException e) {
                if (running) {
                    e.printStackTrace();
                }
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

            // Process request (BLOCKING - but in thread pool so it's OK!)
            byte[] response = store.processRequest(appPayload);

            // Extract flag from first byte
            boolean wasForwarded = (response[0] == 1);

            // Extract actual response (skip first byte)
            byte[] appResponse = new byte[response.length - 1];
            System.arraycopy(response, 1, appResponse, 0, appResponse.length);

            boolean isInternalFailure = appResponse.length == 2 &&
                    appResponse[0] == 0x08 &&
                    appResponse[1] == 0x04;

            // Cache logic
            if (!isInternalFailure) {
//                if (wasForwarded || appResponse.length < 200) {
//                    cache.put(messageBS, appResponse);
//                }
                if (appResponse.length < 500) {
                    cache.put(messageBS, appResponse);
                }
            }

            byte[] protocolResponse = buildProtocolResponse(messageId, appResponse);

//            // DEBUG
//            System.err.println("[SEND] Response length: " + protocolResponse.length +
//                    ", appResponse length: " + appResponse.length +
//                    ", first bytes: " + String.format("0x%02X 0x%02X 0x%02X",
//                    appResponse[0] & 0xFF,
//                    appResponse.length > 1 ? appResponse[1] & 0xFF : 0,
//                    appResponse.length > 2 ? appResponse[2] & 0xFF : 0));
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

    public void stop() {
        this.running = false;
        requestExecutor.shutdownNow();
        socket.close();
    }
}