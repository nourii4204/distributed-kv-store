//
//
//package com.g23.CPEN431.A11;
//
//import ca.NetSysLab.ProtocolBuffers.KeyValueRequest;
//import ca.NetSysLab.ProtocolBuffers.KeyValueResponse;
//import ca.NetSysLab.ProtocolBuffers.Message.Msg;
//import com.google.protobuf.ByteString;
//import com.google.protobuf.InvalidProtocolBufferException;
//
//import java.io.IOException;
//import java.net.*;
//import java.nio.channels.DatagramChannel;
//import java.util.Arrays;
//import java.util.List;
//import java.util.concurrent.ExecutorService;
//import java.util.concurrent.Executors;
//import java.net.StandardSocketOptions;
//import java.util.concurrent.atomic.AtomicInteger;
//
//import static com.g23.CPEN431.A11.KVStore.ERROR_INTERNAL_FAILURE_BYTES;
//import static com.g23.CPEN431.A11.KVStore.ERROR_UNRECOGNIZED_BYTES;
//
///**
// * High-throughput request handler using:
// *  - Multiple receiver threads each with their own socket (SO_REUSEPORT)
// *  - Virtual thread per request (no semaphore bottleneck)
// *  - Large socket buffers
// *
// * AI was used to write this class
// */
//public class RequestReplyHandler {
//
//    private static final int NUM_RECEIVERS    = 16;   // one per 8 vCores on c8g.8xlarge
//    private static final int SOCKET_BUF_SIZE  = 4 * 1024 * 1024; // 4MB
//    private static final int RECV_BUF_SIZE    = 16000;
//
//    private final int         port;
//    private final RequestCache cache;
//    private final KVStore      store;
//    private final ConsistentHashRing hashRing;
//    private final String       myAddress;
//    private volatile boolean   running;
//
//    // One shared send socket (sending is thread-safe on DatagramSocket)
//    private DatagramSocket sendSocket;
//
//    // One executor for receivers (platform threads — blocked on socket.receive)
//    private final ExecutorService receiverExecutor = Executors.newFixedThreadPool(NUM_RECEIVERS);
//
//    // Virtual thread executor for request processing — unlimited concurrency
//    private final ExecutorService requestExecutor = Executors.newThreadPerTaskExecutor(
//            Thread.ofVirtual().factory()
//    );
//
//    private final AtomicInteger pendingCount = new AtomicInteger(0);
//    private static final int MAX_PENDING = 5000;
//
//    private static final byte[] OVERLOAD_BYTES =
//            KeyValueResponse.KVResponse.newBuilder()
//                    .setErrCode(0x03)
//                    .setOverloadWaitTime(100)
//                    .build()
//                    .toByteArray();
//
//    private static final int NUM_SEND_SOCKETS = 8;
//    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
//    private final AtomicInteger sendRobin = new AtomicInteger(0);
//    private ReplicaManager replicaManager;
//
//    public RequestReplyHandler( RequestCache cache, KVStore store,
//                               ConsistentHashRing hashRing, String myAddress, ReplicaManager replicaManager ) {
//        // ignoredSocket kept for API compatibility but we create our own sockets
//        this.port        = extractPort(myAddress);
//        this.cache       = cache;
//        this.store       = store;
//        this.hashRing    = hashRing;
//        this.myAddress   = myAddress;
//        this.running     = true;
//        this.replicaManager = replicaManager;
//    }
//
//    private int extractPort(String address) {
//        return Integer.parseInt(address.split(":")[1]);
//    }
//
//    public void start() {
//        try {
//            // Shared send socket
////            sendSocket = new DatagramSocket();
////            sendSocket.setSendBufferSize(SOCKET_BUF_SIZE);
//            for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
//                sendSockets[i] = new DatagramSocket();
//                sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
//            }
//        } catch (SocketException e) {
//            throw new RuntimeException("Failed to create send socket", e);
//        }
//
//        // Launch receiver threads — each gets its own receive socket
//        for (int i = 0; i < NUM_RECEIVERS; i++) {
//            final int threadId = i;
//            receiverExecutor.submit(() -> receiveLoop(threadId));
//        }
//
//
//    }
//
//    private void receiveLoop(int threadId) {
//        // Each receiver thread owns its socket bound to same port via SO_REUSEPORT
//        try (DatagramSocket recvSocket = createRecvSocket()) {
//            byte[] buf = new byte[RECV_BUF_SIZE];
//
//            while (running) {
//                try {
//                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
//                    recvSocket.receive(packet);
//
//                    // Copy immediately before reusing buf
//                    byte[] data = new byte[packet.getLength()];
//                    System.arraycopy(buf, 0, data, 0, packet.getLength());
//
//                    final InetAddress addr = packet.getAddress();
//                    final int         prt  = packet.getPort();
//
//                    // Dispatch to virtual thread — no semaphore, no blocking
//
//                    int current = pendingCount.incrementAndGet();
////                    if (current > MAX_PENDING) {
////                        pendingCount.decrementAndGet();
////                        sendOverloadResponse(data, addr, prt);
////                        continue;
////                    }
//
//                    requestExecutor.submit(() -> {
//                        try {
//                            handleRequest(data, addr, prt);
//                        } finally {
//                            pendingCount.decrementAndGet();
//                        }
//                    });
//
//                } catch (IOException e) {
//                    if (running) {
//                        System.err.println("[Receiver-" + threadId + "] Error: " + e.getMessage());
//                    }
//                }
//            }
//        } catch (Exception e) {
//            if (running) e.printStackTrace();
//        }
//    }
//
//    private DatagramSocket createRecvSocket() throws IOException {
//        DatagramChannel channel = DatagramChannel.open();
//        channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
//        channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
//        channel.setOption(StandardSocketOptions.SO_SNDBUF, SOCKET_BUF_SIZE);
//        channel.bind(new InetSocketAddress(port));
//        return channel.socket(); // get DatagramSocket from channel
//    }
//
//    // ── Request handling ──────────────────────────────────────────────────────
//
//    private void handleRequest(byte[] packetData, InetAddress clientAddress, int clientPort) {
//        try {
//            Msg request = Msg.parseFrom(packetData);
//            if (request == null) return;
//
//            ByteString messageBS  = request.getMessageID();
//            ByteString payloadBS  = request.getPayload();
//            byte[]     appPayload = payloadBS.toByteArray();
//            byte[]     messageId  = messageBS.toByteArray();
//
//            // Verify checksum
//            long calculatedChecksum = Utils.getChecksum(messageId, appPayload);
//            if (request.getCheckSum() != calculatedChecksum) return;
//
//            KeyValueRequest.KVRequest kvRequest = KeyValueRequest.KVRequest.parseFrom(appPayload);
//
//            // Forwarded request — has real client address embedded
//            if (kvRequest.hasOriginalClientIp() && kvRequest.hasOriginalClientPort()) {
//                byte[]      clientAddrBytes   = kvRequest.getOriginalClientIp().toByteArray();
//                int         realClientPort    = kvRequest.getOriginalClientPort();
//                InetAddress realClientAddress = InetAddress.getByAddress(clientAddrBytes);
//
//                // Check cache
//                byte[] cached = cache.get(messageBS);
//                if (cached != null) {
//                    sendResponse(buildProtocolResponse(messageId, cached),
//                            realClientAddress, realClientPort);
//                    return;
//                }
//
//                handleForwardedRequest(kvRequest, messageId);
//                return;
//            }
//
//            // Check cache
//            byte[] cached = cache.get(messageBS);
//            if (cached != null) {
//                sendResponse(buildProtocolResponse(messageId, cached), clientAddress, clientPort);
//                return;
//            }
//
//            // Check overload
////            if (cache.isOverloaded()) {
////                handleOverloadResponse(request, clientAddress, clientPort);
////                return;
////            }
//
//            // Process request
//            byte[] appResponse = getResponse(appPayload, messageId, clientAddress, clientPort);
//            if (appResponse == null) return; // async forwarded
//
//            boolean isInternalFailure = appResponse.length == 2 &&
//                    appResponse[0] == 0x08 && appResponse[1] == 0x04;
//
//            if (!isInternalFailure && appResponse.length < 200) {
//                cache.put(messageBS, appResponse);
//            }
//
//            sendResponse(buildProtocolResponse(messageId, appResponse), clientAddress, clientPort);
//
//        } catch (Exception e) {
//            e.printStackTrace();
//        }
//    }
//
//    // ── Routing ───────────────────────────────────────────────────────────────
//
//    public byte[] getResponse(byte[] payload, byte[] messageId,
//                              InetAddress clientAddress, int clientPort) throws Exception {
//        try {
//            KeyValueRequest.KVRequest request = KeyValueRequest.KVRequest.parseFrom(payload);
//            int command = request.getCommand();
//
//            // Always-local commands
//            if (command == 0x04 || command == 0x05 || command == 0x06 ||
//                    command == 0x07 || command == 0x08) {
//                return store.processLocalRequest(request, command);
//            }
//
//            // Routed commands
//            if (command == 0x01 || command == 0x02 || command == 0x03) {
//                if (!request.hasKey()) {
//                    return store.processLocalRequest(request, command);
//                }
//
//                String responsibleNode = hashRing.getNode(request.getKey().toByteArray());
//
////                if (responsibleNode.equals(myAddress)) {
////                    return store.processLocalRequest(request, command);
//                if (responsibleNode.equals(myAddress)) {
//                    if (command == 0x01 || command == 0x03) {
//                        byte[] storedValue = command == 0x01 ? store.buildStoredValue(request) : null;
//
//                        // check space before replicating
//                        if (command == 0x01) {
//                            byte[] spaceCheck = store.checkMemory(request);
//                            if (spaceCheck != null) return spaceCheck;
//                        }
//
//                        List<String> replicas = hashRing.getReplicaNodes(request.getKey().toByteArray(), 4);
//                        replicas.remove(myAddress);
//
//                        boolean quorum = replicaManager.replicateAndWait(
//                                (byte) command,
//                                request.getKey().toByteArray(),
//                                storedValue,
//                                replicas);
//
//                        if (!quorum) return ERROR_INTERNAL_FAILURE_BYTES;
//                    }
//
//                    return store.processLocalRequest(request, command);
//
//                } else {
//                    forwardToNode(responsibleNode, request, messageId, clientAddress, clientPort);
//                    return null; // async
//                }
//            }
//
//            return ERROR_UNRECOGNIZED_BYTES;
//
//        } catch (InvalidProtocolBufferException e) {
//            return ERROR_INTERNAL_FAILURE_BYTES;
//        } catch (Exception e) {
//            return ERROR_INTERNAL_FAILURE_BYTES;
//        }
//    }
//
//    // ── Forwarding ────────────────────────────────────────────────────────────
//
//    private void forwardToNode(String targetNode, KeyValueRequest.KVRequest originalRequest,
//                               byte[] messageId, InetAddress clientAddress, int clientPort) {
//        try {
//            KeyValueRequest.KVRequest forwarded = originalRequest.toBuilder()
//                    .setOriginalClientIp(ByteString.copyFrom(clientAddress.getAddress()))
//                    .setOriginalClientPort(clientPort)
//                    .build();
//
//            byte[] forwardedPayload = forwarded.toByteArray();
//            long   checksum         = Utils.getChecksum(messageId, forwardedPayload);
//
//            byte[] forwardedPacket = Msg.newBuilder()
//                    .setMessageID(ByteString.copyFrom(messageId))
//                    .setPayload(ByteString.copyFrom(forwardedPayload))
//                    .setCheckSum(checksum)
//                    .build()
//                    .toByteArray();
//
//            String[]    parts      = targetNode.split(":");
//            InetAddress targetAddr = InetAddress.getByName(parts[0]);
//            int         targetPort = Integer.parseInt(parts[1]);
//
//            for (int attempt = 0; attempt < 3; attempt++) {
//                try {
////                    sendSocket.send(new DatagramPacket(
////                            forwardedPacket, forwardedPacket.length, targetAddr, targetPort));
//                    DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
//                    s.send(new DatagramPacket(
//                            forwardedPacket, forwardedPacket.length, targetAddr, targetPort));
//                    break;
//                } catch (IOException e) {
//                    if (attempt == 2) {
//                        System.err.println("[Forward] Failed to " + targetNode);
//                    } else {
//                        Thread.sleep(50L * (attempt + 1));
//                    }
//                }
//            }
//        } catch (Exception e) {
//            System.err.println("[Forward] Error: " + e.getMessage());
//        }
//    }
//
////    private void handleForwardedRequest(KeyValueRequest.KVRequest forwardedRequest,
////                                        byte[] messageId) {
////        try {
////            byte[]      clientAddrBytes   = forwardedRequest.getOriginalClientIp().toByteArray();
////            int         realClientPort    = forwardedRequest.getOriginalClientPort();
////            InetAddress realClientAddress = InetAddress.getByAddress(clientAddrBytes);
////
////            KeyValueRequest.KVRequest localRequest = forwardedRequest.toBuilder()
////                    .clearOriginalClientIp()
////                    .clearOriginalClientPort()
////                    .build();
////
////            byte[] appResponse = store.processLocalRequest(localRequest, localRequest.getCommand());
////
////            boolean isInternalFailure = appResponse.length == 2 &&
////                    appResponse[0] == 0x08 && appResponse[1] == 0x04;
////
////            if (!isInternalFailure) {
////                cache.put(ByteString.copyFrom(messageId), appResponse);
////            }
////
////            sendResponse(buildProtocolResponse(messageId, appResponse),
////                    realClientAddress, realClientPort);
////
////        } catch (Exception e) {
////            System.err.println("[ForwardedRequest] Error: " + e.getMessage());
////        }
////    }
//private void handleForwardedRequest(KeyValueRequest.KVRequest forwardedRequest,
//                                    byte[] messageId) {
//    try {
//        byte[]      clientAddrBytes   = forwardedRequest.getOriginalClientIp().toByteArray();
//        int         realClientPort    = forwardedRequest.getOriginalClientPort();
//        InetAddress realClientAddress = InetAddress.getByAddress(clientAddrBytes);
//
//        KeyValueRequest.KVRequest localRequest = forwardedRequest.toBuilder()
//                .clearOriginalClientIp()
//                .clearOriginalClientPort()
//                .build();
//
//        int cmd = localRequest.getCommand();
//
//        // ── Replication for writes ────────────────────────────────────────
//        if (cmd == 0x01 || cmd == 0x03) {
//            byte[] storedValue = null;
//
//            if (cmd == 0x01) {
//                // check memory before replicating
//                byte[] spaceCheck = store.checkMemory(localRequest);
//                if (spaceCheck != null) {
//                    sendResponse(buildProtocolResponse(messageId, spaceCheck),
//                            realClientAddress, realClientPort);
//                    return;
//                }
//                storedValue = store.buildStoredValue(localRequest);
//            }
//
//            List<String> replicas = hashRing.getReplicaNodes(
//                    localRequest.getKey().toByteArray(), 4);
//            replicas.remove(myAddress);
//
//            boolean quorum = replicaManager.replicateAndWait(
//                    (byte) cmd,
//                    localRequest.getKey().toByteArray(),
//                    storedValue,
//                    replicas);
//
//            if (!quorum) {
//                sendResponse(buildProtocolResponse(messageId, ERROR_INTERNAL_FAILURE_BYTES),
//                        realClientAddress, realClientPort);
//                return;
//            }
//        }
//
//        // ── Store locally and respond ─────────────────────────────────────
//        byte[] appResponse = store.processLocalRequest(localRequest, cmd);
//
//        boolean isInternalFailure = appResponse.length == 2 &&
//                appResponse[0] == 0x08 && appResponse[1] == 0x04;
//
//        if (!isInternalFailure) {
//            cache.put(ByteString.copyFrom(messageId), appResponse);
//        }
//
//        sendResponse(buildProtocolResponse(messageId, appResponse),
//                realClientAddress, realClientPort);
//
//    } catch (Exception e) {
//        System.err.println("[ForwardedRequest] Error: " + e.getMessage());
//    }
//}
//
//    // ── Helpers ───────────────────────────────────────────────────────────────
//
////    private void handleOverloadResponse(Msg request, InetAddress clientAddress, int clientPort) {
////        try {
////            ByteString messageIdBS = request.getMessageID();
////            byte[] appPayload = KeyValueResponse.KVResponse.newBuilder()
////                    .setErrCode(0x03)
////                    .setOverloadWaitTime(100)
////                    .build()
////                    .toByteArray();
////
////            long checksum = Utils.getChecksum(messageIdBS.toByteArray(), appPayload);
////
////            byte[] response = Msg.newBuilder()
////                    .setMessageID(messageIdBS)
////                    .setPayload(ByteString.copyFrom(appPayload))
////                    .setCheckSum(checksum)
////                    .build()
////                    .toByteArray();
////
////            sendResponse(response, clientAddress, clientPort);
////        } catch (Exception ignored) {}
////    }
//private void sendOverloadResponse(byte[] data, InetAddress addr, int port) {
//    try {
//        // Message ID is bytes 0-15 of the raw packet
//        byte[] messageId = Arrays.copyOfRange(data, 0, 16);
//        sendResponse(buildProtocolResponse(messageId, OVERLOAD_BYTES), addr, port);
//    } catch (Exception ignored) {}
//}
//
//    private byte[] buildProtocolResponse(byte[] messageId, byte[] appPayload) {
//        long checksum = Utils.getChecksum(messageId, appPayload);
//        return Msg.newBuilder()
//                .setMessageID(ByteString.copyFrom(messageId))
//                .setPayload(ByteString.copyFrom(appPayload))
//                .setCheckSum(checksum)
//                .build()
//                .toByteArray();
//    }
//
//    private void sendResponse(byte[] response, InetAddress address, int port) {
//        try {
////            sendSocket.send(new DatagramPacket(response, response.length, address, port));
//            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
//            s.send(new DatagramPacket(response, response.length, address, port));
//        } catch (IOException e) {
//            e.printStackTrace();
//        }
//    }
//
//    public void stop() {
//        running = false;
//        requestExecutor.shutdownNow();
//        receiverExecutor.shutdownNow();
//        if (sendSocket != null) sendSocket.close();
//    }
//}

package com.g23.CPEN431.A11;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import java.io.IOException;
import java.net.*;
import java.nio.channels.DatagramChannel;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.net.StandardSocketOptions;
import java.util.concurrent.atomic.AtomicInteger;

import static com.g23.CPEN431.A11.KVStore.ERROR_INTERNAL_FAILURE_BYTES;
import static com.g23.CPEN431.A11.KVStore.ERROR_UNRECOGNIZED_BYTES;

/**
 * High-throughput request handler with event-driven replication.
 * Writes never block — response is sent from inside the replication callback.
 * AI was used to write this class
 */
public class RequestReplyHandler {

    private static final int NUM_RECEIVERS      = 4;
//    private static final int SOCKET_BUF_SIZE    = 4 * 1024 * 1024;
    private static final int RECV_BUF_SIZE      = 16000;
    private static final int NUM_SEND_SOCKETS   = 8;
    private static final int REPLICATION_FACTOR = 4;

    private final int              port;
    private final RequestCache     cache;
    private final KVStore          store;
    private final ConsistentHashRing hashRing;
    private final String           myAddress;
    private final ReplicaManager   replicaManager;
    private volatile boolean       running;

    private final ExecutorService receiverExecutor =
            Executors.newFixedThreadPool(NUM_RECEIVERS);
    private final ExecutorService requestExecutor  =
            Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory());

    private final DatagramSocket[] sendSockets = new DatagramSocket[NUM_SEND_SOCKETS];
    private final AtomicInteger    sendRobin   = new AtomicInteger(0);

    private static final byte[] OVERLOAD_BYTES =
            KeyValueResponse.KVResponse.newBuilder()
                    .setErrCode(0x03).setOverloadWaitTime(100).build().toByteArray();
    private EpidemicMembership membership;

    public RequestReplyHandler(RequestCache cache, KVStore store,
                               ConsistentHashRing hashRing, String myAddress,
                               ReplicaManager replicaManager, EpidemicMembership membership) {
        this.port           = extractPort(myAddress);
        this.cache          = cache;
        this.store          = store;
        this.hashRing       = hashRing;
        this.myAddress      = myAddress;
        this.replicaManager = replicaManager;
        this.running        = true;
        this.membership = membership;
    }

    private int extractPort(String address) {
        return Integer.parseInt(address.split(":")[1]);
    }

    public void start() {
        try {
            for (int i = 0; i < NUM_SEND_SOCKETS; i++) {
                sendSockets[i] = new DatagramSocket();
//                sendSockets[i].setSendBufferSize(SOCKET_BUF_SIZE);
            }
        } catch (SocketException e) {
            throw new RuntimeException("Failed to create send sockets", e);
        }
        for (int i = 0; i < NUM_RECEIVERS; i++) {
            receiverExecutor.submit(this::receiveLoop);
        }
    }

    public void stop() {
        running = false;
        requestExecutor.shutdownNow();
        receiverExecutor.shutdownNow();
        for (DatagramSocket s : sendSockets) if (s != null) s.close();
    }

    private void receiveLoop() {
        try (DatagramSocket recvSocket = createRecvSocket()) {
            byte[] buf = new byte[RECV_BUF_SIZE];
            while (running) {
                try {
                    DatagramPacket packet = new DatagramPacket(buf, buf.length);
                    recvSocket.receive(packet);
                    byte[] data = new byte[packet.getLength()];
                    System.arraycopy(buf, 0, data, 0, packet.getLength());
                    final InetAddress addr = packet.getAddress();
                    final int         prt  = packet.getPort();
                    requestExecutor.submit(() -> {
                        try { handleRequest(data, addr, prt); }
                        catch (Exception ignored) {}
                    });
                } catch (IOException e) {
                    if (running) System.err.println("[Receiver] Error: " + e.getMessage());
                }
            }
        } catch (Exception e) {
            if (running) e.printStackTrace();
        }
    }

    private DatagramSocket createRecvSocket() throws IOException {
        DatagramChannel channel = DatagramChannel.open();
        channel.setOption(StandardSocketOptions.SO_REUSEPORT, true);
//        channel.setOption(StandardSocketOptions.SO_RCVBUF, SOCKET_BUF_SIZE);
//        channel.setOption(StandardSocketOptions.SO_SNDBUF, SOCKET_BUF_SIZE);
        channel.bind(new InetSocketAddress(port));
        return channel.socket();
    }

    private void handleRequest(byte[] packetData, InetAddress clientAddress, int clientPort) {
        try {
            Msg request = Msg.parseFrom(packetData);
            if (request == null) return;

            ByteString messageBS  = request.getMessageID();
            ByteString payloadBS  = request.getPayload();
            byte[]     appPayload = payloadBS.toByteArray();
            byte[]     messageId  = messageBS.toByteArray();

            if (request.getCheckSum() != Utils.getChecksum(messageId, appPayload)) return;

            KeyValueRequest.KVRequest kvRequest =
                    KeyValueRequest.KVRequest.parseFrom(appPayload);

            // Forwarded request
            if (kvRequest.hasOriginalClientIp() && kvRequest.hasOriginalClientPort()) {
                byte[]      addrBytes = kvRequest.getOriginalClientIp().toByteArray();
                int         realPort  = kvRequest.getOriginalClientPort();
                InetAddress realAddr  = InetAddress.getByAddress(addrBytes);

                byte[] cached = cache.get(messageBS);
                if (cached != null) {
                    sendResponse(buildProtocolResponse(messageId, cached), realAddr, realPort);
                    return;
                }
                handleForwardedRequest(kvRequest, messageId);
                return;
            }

            // Check cache
            byte[] cached = cache.get(messageBS);
            if (cached != null) {
                sendResponse(buildProtocolResponse(messageId, cached), clientAddress, clientPort);
                return;
            }

            routeRequest(kvRequest, messageId, clientAddress, clientPort);

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
    private void routeRequest(KeyValueRequest.KVRequest request, byte[] messageId,
                              InetAddress clientAddress, int clientPort) {
        try {
            int command = request.getCommand();

            // Always-local commands
            if (command == 0x04 || command == 0x05 || command == 0x06 ||
                    command == 0x07 || command == 0x08) {
                byte[] response = store.processLocalRequest(request, command);
                sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
                return;
            }

            if (command == 0x01 || command == 0x02 || command == 0x03) {
                if (!request.hasKey()) {
                    byte[] response = store.processLocalRequest(request, command);
                    sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
                    return;
                }

                byte[] keyBytes = request.getKey().toByteArray();
                List<String> replicas = hashRing.getReplicaNodes(keyBytes, REPLICATION_FACTOR);
                String primary = hashRing.getNode(keyBytes);

                if (command == 0x02) { // GET

                    String effectivePrimary = pickAvailablePrimary(replicas);

                    // Reads must go through the effective primary only.
                    if (effectivePrimary.equals(myAddress)) {
                        handlePrimary(request, command, messageId, clientAddress, clientPort);
                    } else {
                        forwardToNode(effectivePrimary, request, messageId, clientAddress, clientPort);
                    }

                    return;
                }

                // PUT / DELETE — route to primary only
                if (primary.equals(myAddress)) {
                    handlePrimary(request, command, messageId, clientAddress, clientPort);
                } else {
                    forwardToNode(primary, request, messageId, clientAddress, clientPort);
                }
                return;
            }

            sendResponse(buildProtocolResponse(messageId, ERROR_UNRECOGNIZED_BYTES),
                    clientAddress, clientPort);

        } catch (Exception e) {
            sendResponse(buildProtocolResponse(messageId, ERROR_INTERNAL_FAILURE_BYTES),
                    clientAddress, clientPort);
        }
    }

    private String pickAvailablePrimary(List<String> replicas) {
        for (String replica : replicas) {
            if (membership.isAlive(replica) && !membership.isPending(replica)) {
                return replica;
            }
        }

        for (String replica : replicas) {
            if (membership.isAlive(replica)) {
                return replica;
            }
        }

        return replicas.get(0);
    }



//    private void routeRequest(KeyValueRequest.KVRequest request, byte[] messageId,
//                              InetAddress clientAddress, int clientPort) {
//        try {
//            int command = request.getCommand();
//
//            // always-local
//            if (command == 0x04 || command == 0x05 || command == 0x06 ||
//                    command == 0x07 || command == 0x08) {
//                byte[] response = store.processLocalRequest(request, command);
//                sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
//                return;
//            }
//
//            if (command == 0x01 || command == 0x02 || command == 0x03) {
//                if (!request.hasKey()) {
//                    byte[] response = store.processLocalRequest(request, command);
//                    sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
//                    return;
//                }
//
//                String node = hashRing.getNode(request.getKey().toByteArray());
//
//                if (node.equals(myAddress)) {
//                    handlePrimary(request, command, messageId, clientAddress, clientPort);
//                } else {
//                    if (command == 0x02) {
//                        if (!request.hasKey()) {
//                            byte[] response = store.processLocalRequest(request, command);
//                            sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
//                            return;
//                        }
//
//                        byte[] keyBytes = request.getKey().toByteArray();
//                        List<String> replicas = hashRing.getReplicaNodes(keyBytes, REPLICATION_FACTOR);
//
//                        // If I am a replica and I have the key locally, serve it
//                        if (replicas.contains(myAddress)) {
//                            byte[] response = store.processLocalRequest(request, command);
//                            // If key not found locally, fall through to forward to primary
//                            if (isKeyFound(response)) {
//                                sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
//                                return;
//                            }
//                        }
//
//                        // Forward to primary
//                        String node = replicas.isEmpty() ? hashRing.getNode(keyBytes) : replicas.get(0);
//                        if (node.equals(myAddress)) {
//                            byte[] response = store.processLocalRequest(request, command);
//                            sendResponse(buildProtocolResponse(messageId, response), clientAddress, clientPort);
//                        } else {
//                            forwardToNode(node, request, messageId, clientAddress, clientPort);
//                        }
//                        return;
//                    }
//                    else{
//                        forwardToNode(node, request, messageId, clientAddress, clientPort);
//                    }
//
//                }
//                return;
//            }
//
//            sendResponse(buildProtocolResponse(messageId, ERROR_UNRECOGNIZED_BYTES),
//                    clientAddress, clientPort);
//
//        } catch (Exception e) {
//            sendResponse(buildProtocolResponse(messageId, ERROR_INTERNAL_FAILURE_BYTES),
//                    clientAddress, clientPort);
//        }
//    }

    /**
     * This node is the primary for this key.
     * GET: respond immediately.
     * PUT/DELETE: replicate async, respond in callback — no blocking.
     */
//    private void handlePrimary(KeyValueRequest.KVRequest request, int command,
//                               byte[] messageId, InetAddress clientAddress, int clientPort) {
//        // GET — no replication needed
//        if (command == 0x02) {
//            byte[] response = store.processLocalRequest(request, command);
//            cacheAndSend(messageId, response, clientAddress, clientPort);
//            return;
//        }
//
//        // PUT — check memory before replicating
//        if (command == 0x01) {
//            byte[] spaceCheck = store.checkMemory(request);
//            if (spaceCheck != null) {
//                sendResponse(buildProtocolResponse(messageId, spaceCheck),
//                        clientAddress, clientPort);
//                return;
//            }
//        }
//
//        // PUT or DELETE — event-driven replication
//        byte[]       rawKey      = request.getKey().toByteArray();
//        byte[]       storedValue = command == 0x01 ? store.buildStoredValue(request) : null;
//        List<String> replicas    = hashRing.getReplicaNodes(rawKey, REPLICATION_FACTOR);
//        replicas.remove(myAddress);
//
//        replicaManager.replicateAsync((byte) command, rawKey, storedValue, replicas,
//                quorum -> {
//                    if (!quorum) {
//                        sendResponse(buildProtocolResponse(messageId, ERROR_INTERNAL_FAILURE_BYTES),
//                                clientAddress, clientPort);
//                        return;
//                    }
//                    byte[] response = store.processLocalRequest(request, command);
//                    cacheAndSend(messageId, response, clientAddress, clientPort);
//                });
//        // returns here immediately — callback handles the response
//    }
    private void handlePrimary(KeyValueRequest.KVRequest request, int command,
                               byte[] messageId, InetAddress clientAddress, int clientPort) {
        if (command == 0x02) {
            byte[] response = store.processLocalRequest(request, command);
            cacheAndSend(messageId, response, clientAddress, clientPort);
            return;
        }

        long t0 = System.nanoTime();

        if (command == 0x01) {
            byte[] spaceCheck = store.validateAndCheckMemory(request);
            if (spaceCheck != null) {
                sendResponse(buildProtocolResponse(messageId, spaceCheck), clientAddress, clientPort);
                return;
            }
        }


        byte[] rawKey      = request.getKey().toByteArray();
        byte[] storedValue = command == 0x01 ? store.buildStoredValue(request) : null;

        List<String> replicas = hashRing.getReplicaNodes(rawKey, REPLICATION_FACTOR);
        replicas.remove(myAddress);
        replicas.removeIf(r -> !membership.isAlive(r) || membership.isPending(r));

        if (command == 0x01) {
            byte[] response = store.put(request.getKey(), storedValue);
            cacheAndSend(messageId, response, clientAddress, clientPort);
            replicaManager.replicateAsync((byte) command, rawKey, storedValue, replicas,
                    ignored -> {});
            return;
        }

        replicaManager.replicateAsync((byte) command, rawKey, storedValue, replicas,
                quorum -> {
                    if (!quorum) {
                        sendResponse(buildProtocolResponse(messageId, ERROR_INTERNAL_FAILURE_BYTES),
                                clientAddress, clientPort);
                        return;
                    }
                    byte[] response;
                    if (command == 0x01) {
                        response = store.put(request.getKey(), storedValue);
                    } else {
                        // DELETE — goes through normal path
                        response = store.processLocalRequest(request, command);
                    }
                    cacheAndSend(messageId, response, clientAddress, clientPort);
                });
    }

    private void handleForwardedRequest(KeyValueRequest.KVRequest forwardedRequest,
                                        byte[] messageId) {
        try {
            byte[]      addrBytes = forwardedRequest.getOriginalClientIp().toByteArray();
            int         realPort  = forwardedRequest.getOriginalClientPort();
            InetAddress realAddr  = InetAddress.getByAddress(addrBytes);

            KeyValueRequest.KVRequest local = forwardedRequest.toBuilder()
                    .clearOriginalClientIp().clearOriginalClientPort().build();

            int cmd = local.getCommand();

            // GET — no replication
            if (cmd == 0x02) {
                byte[] response = store.processLocalRequest(local, cmd);
                cacheAndSend(messageId, response, realAddr, realPort);
                return;
            }

            // PUT — check memory
            if (cmd == 0x01) {
                byte[] spaceCheck = store.validateAndCheckMemory(local);
                if (spaceCheck != null) {
                    sendResponse(buildProtocolResponse(messageId, spaceCheck), realAddr, realPort);
                    return;
                }
            }

            if (cmd == 0x01 || cmd == 0x03) {
                byte[]       rawKey      = local.getKey().toByteArray();
                byte[]       storedValue = cmd == 0x01 ? store.buildStoredValue(local) : null;
                List<String> replicas    = hashRing.getReplicaNodes(rawKey, REPLICATION_FACTOR);
                replicas.remove(myAddress);
                replicas.removeIf(r -> !membership.isAlive(r) || membership.isPending(r));

                if (cmd == 0x01) {
                    byte[] response = store.put(local.getKey(), storedValue);
                    cacheAndSend(messageId, response, realAddr, realPort);
                    replicaManager.replicateAsync((byte) cmd, rawKey, storedValue, replicas,
                            ignored -> {});
                    return;
                }

                replicaManager.replicateAsync((byte) cmd, rawKey, storedValue, replicas,
                        quorum -> {
                            if (!quorum) {
                                sendResponse(buildProtocolResponse(
                                        messageId, ERROR_INTERNAL_FAILURE_BYTES), realAddr, realPort);
                                return;
                            }
                            byte[] response = store.processLocalRequest(local, cmd);
                            cacheAndSend(messageId, response, realAddr, realPort);
                        });
                return;
            }

            byte[] response = store.processLocalRequest(local, cmd);
            cacheAndSend(messageId, response, realAddr, realPort);

        } catch (Exception e) {
            System.err.println("[ForwardedRequest] Error: " + e.getMessage());
        }
    }

    private void forwardToNode(String targetNode, KeyValueRequest.KVRequest originalRequest,
                               byte[] messageId, InetAddress clientAddress, int clientPort) {
        try {
            KeyValueRequest.KVRequest forwarded = originalRequest.toBuilder()
                    .setOriginalClientIp(ByteString.copyFrom(clientAddress.getAddress()))
                    .setOriginalClientPort(clientPort)
                    .build();

            byte[] forwardedPayload = forwarded.toByteArray();
            byte[] forwardedPacket  = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId))
                    .setPayload(ByteString.copyFrom(forwardedPayload))
                    .setCheckSum(Utils.getChecksum(messageId, forwardedPayload))
                    .build().toByteArray();

            String[]    parts      = targetNode.split(":");
            InetAddress targetAddr = InetAddress.getByName(parts[0]);
            int         targetPort = Integer.parseInt(parts[1]);

            for (int attempt = 0; attempt < 3; attempt++) {
                try {
                    DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
                    s.send(new DatagramPacket(forwardedPacket, forwardedPacket.length,
                            targetAddr, targetPort));
                    break;
                } catch (IOException e) {
                    if (attempt == 2) System.err.println("[Forward] Failed to " + targetNode);
                    else Thread.sleep(50L * (attempt + 1));
                }
            }
        } catch (Exception e) {
            System.err.println("[Forward] Error: " + e.getMessage());
        }
    }

    private void cacheAndSend(byte[] messageId, byte[] appResponse,
                              InetAddress address, int port) {
        boolean isFailure = appResponse.length == 2 &&
                appResponse[0] == 0x08 && appResponse[1] == 0x04;
        if (!isFailure && appResponse.length < 200) {
            cache.put(ByteString.copyFrom(messageId), appResponse);
        }
        sendResponse(buildProtocolResponse(messageId, appResponse), address, port);
    }

    private byte[] buildProtocolResponse(byte[] messageId, byte[] appPayload) {
        long checksum = Utils.getChecksum(messageId, appPayload);
        return Msg.newBuilder()
                .setMessageID(ByteString.copyFrom(messageId))
                .setPayload(ByteString.copyFrom(appPayload))
                .setCheckSum(checksum)
                .build().toByteArray();
    }

    private void sendResponse(byte[] response, InetAddress address, int port) {
        try {
            DatagramSocket s = sendSockets[sendRobin.getAndIncrement() % NUM_SEND_SOCKETS];
            s.send(new DatagramPacket(response, response.length, address, port));
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    private boolean isKeyFound(byte[] appResponse) {
        try {
            KeyValueResponse.KVResponse r = KeyValueResponse.KVResponse.parseFrom(appResponse);
            return r.getErrCode() == 0x00; // ERR_OK
        } catch (Exception e) {
            return false;
        }
    }
}
