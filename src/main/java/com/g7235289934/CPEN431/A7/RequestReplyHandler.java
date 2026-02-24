package com.g7235289934.CPEN431.A7;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

import static com.g7235289934.CPEN431.A7.KVStore.ERROR_INTERNAL_FAILURE_BYTES;
import static com.g7235289934.CPEN431.A7.KVStore.ERROR_UNRECOGNIZED_BYTES;

// Ai was used to write this class
public class RequestReplyHandler {
    private final DatagramSocket socket;
    private final RequestCache cache;
    private final KVStore store;
    private final ConsistentHashRing hashRing;
    private volatile boolean running;



    // Thread pool for handling requests (including forwarding)

    private final ExecutorService receiverExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().factory()
    );
    private final ExecutorService requestExecutor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().factory()
    );
    private final Semaphore requestLimit = new Semaphore(4);

    private final String myAddress;

    public RequestReplyHandler(DatagramSocket socket, RequestCache cache, KVStore store,
                               ConsistentHashRing hashRing, String myAddress) {
        this.socket = socket;
        this.cache = cache;
        this.store = store;
        this.hashRing = hashRing;
        this.running = true;
        this.myAddress = myAddress;
    }

    /**
     * Start multiple receiver threads
     */
    public void start() {
        // Launch 4 receiver threads
        for (int i = 0; i < 4; i++) {
            final int threadId = i;
            receiverExecutor.submit(() -> receiveLoop(threadId));
        }
    }

    /**
     * Receiver loop - each thread receives packets independently
     */
    private void receiveLoop(int threadId) {
        // Each thread needs its own receive buffer
        byte[] receiveBuffer = new byte[16000];

        while (running) {
            try {
                // 1. Receive packet
                DatagramPacket packet = new DatagramPacket(receiveBuffer, receiveBuffer.length);
                socket.receive(packet);

                // 2. Copy data immediately (don't reuse buffer!)
                byte[] packetData = new byte[packet.getLength()];
                System.arraycopy(packet.getData(), 0, packetData, 0, packet.getLength());

                InetAddress clientAddress = packet.getAddress();
                int clientPort = packet.getPort();

                // 3. Handle in worker thread pool (don't block receiver!)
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
                    System.err.println("[Receiver-" + threadId + "] Error: " + e.getMessage());
                }
            }
        }
    }

//    /**
//     * Main loop - only receives packets, spawns threads for handling
//     */
//    public void start() {
//        while (running) {
//            try {
//                // 1. Receive packet
//                byte[] receiveBuffer = new byte[16000];
//                DatagramPacket packet = new DatagramPacket(receiveBuffer, receiveBuffer.length);
//                socket.receive(packet);
//
//                // 2. Copy data immediately
//                byte[] packetData = new byte[packet.getLength()];
//                System.arraycopy(packet.getData(), 0, packetData, 0, packet.getLength());
//
//                InetAddress clientAddress = packet.getAddress();
//                int clientPort = packet.getPort();
//
//                // 3. Handle in thread pool (don't block receive loop!)
//                requestExecutor.submit(() -> {
//                    try {
//                        requestLimit.acquire();
//                        try {
//                            handleRequest(packetData, clientAddress, clientPort);
//                        } finally {
//                            requestLimit.release();
//                        }
//                    } catch (InterruptedException e) {
//                        Thread.currentThread().interrupt();
//                    }
//                });
//
//            } catch (IOException e) {
//                if (running) {
//                    e.printStackTrace();
//                }
//            }
//        }
//    }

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


            KeyValueRequest.KVRequest kvRequest = KeyValueRequest.KVRequest.parseFrom(appPayload);

            // Check if this is a forwarded request
            if (kvRequest.hasOriginalClientIp() && kvRequest.hasOriginalClientPort()) {
                // Extract real client address
                byte[] clientAddrBytes = kvRequest.getOriginalClientIp().toByteArray();
                int realClientPort = kvRequest.getOriginalClientPort();
                InetAddress realClientAddress = InetAddress.getByAddress(clientAddrBytes);

                // *** CHECK CACHE FOR FORWARDED REQUEST ***
                byte[] cached = cache.get(messageBS);
                if (cached != null) {
                    byte[] protocolResponse = buildProtocolResponse(messageId, cached);
                    sendResponse(protocolResponse, realClientAddress, realClientPort);
                    return;
                }

                // Not cached - process forwarded request
                handleForwardedRequest(kvRequest, messageId, appPayload);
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
            byte[] appResponse = getResponse(appPayload,  messageId, clientAddress, clientPort);

            if(appResponse == null){
                return;
            }



            boolean isInternalFailure = appResponse.length == 2 &&
                    appResponse[0] == 0x08 &&
                    appResponse[1] == 0x04;

            // Cache logic
            if (!isInternalFailure) {
//                if (wasForwarded || appResponse.length < 200) {
//                    cache.put(messageBS, appResponse);
//                }
                if (appResponse.length < 200) {
                    cache.put(messageBS, appResponse);
                }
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

    public void stop() {
        this.running = false;
        requestExecutor.shutdownNow();
        receiverExecutor.shutdownNow();
        socket.close();
    }

    public byte[] getResponse(byte[] payload, byte[] messageId, InetAddress clientAddress, int clientPort) throws Exception {

        try {
            KeyValueRequest.KVRequest request = KeyValueRequest.KVRequest.parseFrom(payload);


            int command = request.getCommand();

            // Commands that are always local (no routing)
            if (command == 0x04 || // Shutdown
                    command == 0x05 || // Wipeout
                    command == 0x06 || // IsAlive
                    command == 0x07 || // GetPID
                    command == 0x08) { // GetMembershipCount

                return store.processLocalRequest(request, command);
            }

            // Commands that need routing: PUT/GET/REMOVE
            if (command == 0x01 || command == 0x02 || command == 0x03) {

                if (!request.hasKey()) {
                    return store.processLocalRequest(request, command);
                }

                // Check ownership
                ByteString key = request.getKey();
                String responsibleNode = hashRing.getNode(key.toByteArray());

                if (responsibleNode.equals(myAddress)) {
                    // I own this key - process locally
                    return store.processLocalRequest(request, command);
                } else {
                    // Forward to responsible node
//                    KeyValueRequest.KVRequest.Builder forwardedRequest = request.toBuilder();
//                    forwardedRequest.setOriginalClientIp(ByteString.copyFrom(clientAddress.getAddress()));
//                    forwardedRequest.setOriginalClientPort(clientPort);
//
//                    byte[] forwardedPayload = forwardedRequest.build().toByteArray();
//
//
//                    long newChecksum = Utils.getChecksum(messageId, forwardedPayload);
//
//                    Msg forwardedMsg = Msg.newBuilder()
//                            .setMessageID(ByteString.copyFrom(messageId)) // SAME messageID!
//                            .setPayload(ByteString.copyFrom(forwardedPayload))
//                            .setCheckSum(newChecksum)
//                            .build();
//
//                    byte[] forwardedPacket = forwardedMsg.toByteArray();
//
//                    String[] parts = responsibleNode.split(":");
//                    InetAddress address = InetAddress.getByName(parts[0]);
//                    int udpClientPort = Integer.parseInt(parts[1]);
//                    NodeConnection nodeConnect = new NodeConnection(address, udpClientPort);
//
//                    byte[] response = nodeConnect.run(forwardedPacket, messageId);
//                    return response;// WAS forwarded
                    forwardToNode(responsibleNode, request,  messageId,
                            clientAddress, clientPort);
                    return null;
                }
            }

            // Unknown command
            return ERROR_UNRECOGNIZED_BYTES;

        } catch (InvalidProtocolBufferException e) {
            return ERROR_INTERNAL_FAILURE_BYTES;
        } catch (Exception e) {
            return ERROR_INTERNAL_FAILURE_BYTES;
        }
    }

    private void forwardToNode(String targetNode, KeyValueRequest.KVRequest originalRequest,
                                byte[] messageId,
                               InetAddress clientAddress, int clientPort) {
        try {
            // Rebuild KVRequest with client info added
            KeyValueRequest.KVRequest.Builder forwardedRequest = originalRequest.toBuilder();
            forwardedRequest.setOriginalClientIp(ByteString.copyFrom(clientAddress.getAddress()));
            forwardedRequest.setOriginalClientPort(clientPort);

            byte[] forwardedPayload = forwardedRequest.build().toByteArray();



            long newChecksum = Utils.getChecksum(messageId, forwardedPayload);

            Msg forwardedMsg = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId)) // SAME messageID!
                    .setPayload(ByteString.copyFrom(forwardedPayload))
                    .setCheckSum(newChecksum)
                    .build();

            byte[] forwardedPacket = forwardedMsg.toByteArray();

            // Send to Node B with retries
            String[] parts = targetNode.split(":");
            InetAddress targetAddr = InetAddress.getByName(parts[0]);
            int targetPort = Integer.parseInt(parts[1]);

            DatagramSocket socket = new DatagramSocket();
            for (int attempt = 0; attempt < 3; attempt++) {
                try {
                    DatagramPacket packet = new DatagramPacket(
                            forwardedPacket, forwardedPacket.length, targetAddr, targetPort
                    );
                    socket.send(packet);
                    break; // Success
                } catch (IOException e) {
                    if (attempt == 2) {
                        System.err.println("[Forward] Failed to " + targetNode);
                    } else {
                        Thread.sleep(50 * (attempt + 1));
                    }
                }
            }
            socket.close();

        } catch (Exception e) {
            System.err.println("[Forward] Error: " + e.getMessage());
        }
    }

    private void handleForwardedRequest(KeyValueRequest.KVRequest forwardedRequest,
                                        byte[] messageId, byte[] originalPayload) {
        try {
            // Extract real client address
            byte[] clientAddrBytes = forwardedRequest.getOriginalClientIp().toByteArray();
            int realClientPort = forwardedRequest.getOriginalClientPort();
            InetAddress realClientAddress = InetAddress.getByAddress(clientAddrBytes);

            // Create clean KVRequest without forwarding fields for local processing
            KeyValueRequest.KVRequest.Builder cleanRequest = forwardedRequest.toBuilder();
            cleanRequest.clearOriginalClientIp();
            cleanRequest.clearOriginalClientPort();

            KeyValueRequest.KVRequest localRequest = cleanRequest.build();

            // Process locally (Node B owns this key)
            byte[] appResponse = store.processLocalRequest(localRequest, localRequest.getCommand());

            // Remove flag byte if present
//            byte[] appResponse = (response.length > 0 && (response[0] == 0 || response[0] == 1))
//                    ? Arrays.copyOfRange(response, 1, response.length)
//                    : response;

            boolean isInternalFailure = appResponse.length == 2 &&
                    appResponse[0] == 0x08 &&
                    appResponse[1] == 0x04;

            if (!isInternalFailure) {
                cache.put(ByteString.copyFrom(messageId), appResponse);
            }

            // Build protocol response with SAME messageID
            byte[] protocolResponse = buildProtocolResponse(messageId, appResponse);

            // Send directly to REAL client
            sendResponse(protocolResponse, realClientAddress, realClientPort);

        } catch (Exception e) {
            System.err.println("[ForwardedRequest] Error: " + e.getMessage());
        }
    }
}