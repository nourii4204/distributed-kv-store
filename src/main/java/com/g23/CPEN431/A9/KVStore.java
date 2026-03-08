package com.g23.CPEN431.A9;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.protobuf.ByteString;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Key-Value Store - Application Layer
 * AI was used to help in writing this class
 */
public class KVStore {

    private static final int MAX_KEY_SIZE = 32;
    private static final int MAX_VALUE_SIZE = 10000;
    private static final long MAX_KVSTORE_MEMORY = 40 * 1024 * 1024;

    // Pre-built response objects (reused to avoid allocations)
    private static final KVResponse ERROR_NON_EXISTENT =
            KVResponse.newBuilder().setErrCode(0x01).build();
    private static final KVResponse ERROR_OUT_OF_SPACE =
            KVResponse.newBuilder().setErrCode(0x02).build();
    private static final KVResponse ERROR_INTERNAL_FAILURE =
            KVResponse.newBuilder().setErrCode(0x04).build();
    private static final KVResponse ERROR_UNRECOGNIZED =
            KVResponse.newBuilder().setErrCode(0x05).build();
    private static final KVResponse ERROR_INVALID_KEY =
            KVResponse.newBuilder().setErrCode(0x06).build();
    private static final KVResponse ERROR_INVALID_VALUE =
            KVResponse.newBuilder().setErrCode(0x07).build();
    private static final KVResponse SUCCESS =
            KVResponse.newBuilder()
                    .setErrCode(0x00)
                    .setPid(0)  // Force a field to exist (will be overwritten for getPID)
                    .build();

    // Pre-serialized byte arrays for common responses
    public static final byte[] ERROR_INTERNAL_FAILURE_BYTES = ERROR_INTERNAL_FAILURE.toByteArray();
    public static final byte[] ERROR_UNRECOGNIZED_BYTES = ERROR_UNRECOGNIZED.toByteArray();


    private final ConcurrentHashMap<ByteString, byte[]> store;
    private final RequestCache cache;

    private final long PID;
    private final ConsistentHashRing hashRing;
    private final String myAddress;

    private final AtomicLong kvStoreMemoryUsed = new AtomicLong(0);

    private  RequestReplyHandler handler;
    private EpidemicMembership epidemicMembership;

    public KVStore(RequestCache cache, long pid, ConsistentHashRing hashRing, String myAddress) {
        this.store = new ConcurrentHashMap<>(16000);
        this.cache = cache;
        this.PID = pid;
        this.hashRing = hashRing;
        this.myAddress = myAddress;

    }


    public void setShutdownTargets(
            RequestReplyHandler handler,
            EpidemicMembership epidemicMembership) {

        this.handler = handler;
        this.epidemicMembership = epidemicMembership;

    }

//        /**
//         * Process request - handles both routing and execution
//         * @param payload Raw KVRequest bytes
//         * @return Raw KVResponse bytes
//         */
//        public byte[] processRequest(byte[] payload) {
//
//            try {
//                KVRequest request = KVRequest.parseFrom(payload);
//                int command = request.getCommand();
//
//                // Commands that are always local (no routing)
//                if (command == 0x04 || // Shutdown
//                        command == 0x05 || // Wipeout
//                        command == 0x06 || // IsAlive
//                        command == 0x07 || // GetPID
//                        command == 0x08) { // GetMembershipCount
//
//                    byte[] response = processLocalRequest(request, command);
//                    // Prepend "not forwarded" flag (0)
//                    return prependFlag(response, false);
//                }
//
//                // Commands that need routing: PUT/GET/REMOVE
//                if (command == 0x01 || command == 0x02 || command == 0x03) {
//
//                    if (!request.hasKey()) {
//                        byte[] response = processLocalRequest(request, command);
//                        return prependFlag(response, false);
//                    }
//
//                    // Check ownership
//                    ByteString key = request.getKey();
//                    String responsibleNode = hashRing.getNode(key.toByteArray());
//
//                    if (responsibleNode.equals(myAddress)) {
//                        // I own this key - process locally
//                        byte[] response = processLocalRequest(request, command);
//                        return prependFlag(response, false);  // NOT forwarded
//                    } else {
//                        // Forward to responsible node
//                        byte[] response = null;   // WAS forwarded
//                    }
//                }
//
//                // Unknown command
//                return prependFlag(ERROR_UNRECOGNIZED_BYTES, false);
//
//            } catch (InvalidProtocolBufferException e) {
//                return prependFlag(ERROR_INTERNAL_FAILURE_BYTES, false);
//            } catch (Exception e) {
//                return prependFlag(ERROR_INTERNAL_FAILURE_BYTES, false);
//            }
//        }
//
//    // Helper method to prepend flag byte
//    private byte[] prependFlag(byte[] response, boolean wasForwarded) {
//        byte[] result = new byte[response.length + 1];
//        result[0] = (byte) (wasForwarded ? 1 : 0);
//        System.arraycopy(response, 0, result, 1, response.length);
//        return result;
//    }


    /**
     * Process request locally (I own this key or special command)
     */
    public byte[] processLocalRequest(KVRequest request, int command) {
        switch (command) {
            case 0x01:
                return handlePut(request).toByteArray();  // ← Just return directly!

            case 0x02:
                return handleGet(request).toByteArray();

            case 0x03:
                return handleRemove(request).toByteArray();

            case 0x04:
                return handleShutdown().toByteArray();

            case 0x05:
                handleWipeout();
                return KVResponse.newBuilder().setErrCode(0x00).build().toByteArray();

            case 0x06:
                return KVResponse.newBuilder().setErrCode(0x00).build().toByteArray();

            case 0x07:
                return handleGetPID().toByteArray();

            case 0x08:
                return handleGetMembershipCount().toByteArray();

            default:
                return KVResponse.newBuilder().setErrCode(0x05).build().toByteArray();
        }
    }

//    /**
//     * Forward request to another node via UDP
//     */
//    private  byte[] forwardRequest(String targetNode, byte[] payload) {
//        try {
//
//
////            // Simple protocol: just send raw KVRequest bytes, get raw KVResponse bytes
////            String[] parts = targetNode.split(":");
////            InetAddress address = InetAddress.getByName(parts[0]);
////            int udpClientPort = Integer.parseInt(parts[1]);
////            NodeConnection nodeConnect = new NodeConnection(address, udpClientPort);
////            byte[] response = nodeConnect.run(payload);
//
//
//
//            return null;
//
//        } catch (Exception e) {
//            System.err.println("[KVStore] Forward failed: " + e.getMessage());
//            return ERROR_INTERNAL_FAILURE_BYTES;
//        }
//    }

    /**
     * Handle PUT - prepend 4-byte version to value
     */
    private KVResponse handlePut(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY;
        if (!request.hasValue()) return ERROR_INVALID_VALUE;

        ByteString key = request.getKey();
        ByteString value = request.getValue();
        int keySize = key.size();
        int valueSize = value.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) return ERROR_INVALID_KEY;
        if (valueSize > MAX_VALUE_SIZE) return ERROR_INVALID_VALUE;

        int version = request.hasVersion() ? request.getVersion() : 0;

        byte[] newStoredValue = new byte[4 + valueSize];
        newStoredValue[0] = (byte) (version >>> 24);
        newStoredValue[1] = (byte) (version >>> 16);
        newStoredValue[2] = (byte) (version >>> 8);
        newStoredValue[3] = (byte) version;
        byte[] valueBytes = value.toByteArray();
        System.arraycopy(valueBytes, 0, newStoredValue, 4, valueSize);

        long newSize = keySize + newStoredValue.length + 48;

        // Use atomic compute to avoid race condition
        final boolean[] outOfSpace = {false};

        store.compute(key, (k, oldValue) -> {
            if (oldValue == null) {
                // New key
                if (kvStoreMemoryUsed.get() + newSize > MAX_KVSTORE_MEMORY) {
                    outOfSpace[0] = true;
                    return null;  // Don't store
                }
                kvStoreMemoryUsed.addAndGet(newSize);
            } else {
                // Existing key
                long oldSize = keySize + oldValue.length + 48;
                long delta = newSize - oldSize;
                if (delta > 0 && kvStoreMemoryUsed.get() + delta > MAX_KVSTORE_MEMORY) {
                    outOfSpace[0] = true;
                    return oldValue;  // Keep old value
                }
                kvStoreMemoryUsed.addAndGet(delta);
            }
            return newStoredValue;
        });

        if (outOfSpace[0]) return ERROR_OUT_OF_SPACE;
        return SUCCESS;
    }

    /**
     * Handle GET - extract version and value with zero-copy optimization
     */
    private KVResponse handleGet(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY;

        ByteString key = request.getKey();
        int keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) {
            return ERROR_INVALID_KEY;
        }
        if (request.hasValue()) {
            return ERROR_INVALID_VALUE;
        }

        byte[] storedValue = store.get(key);

        if (storedValue == null) {
            return ERROR_NON_EXISTENT;
        }

//        // DEBUG
//        System.err.println("[GET] Stored value length: " + storedValue.length +
//                ", first bytes: " + String.format("0x%02X 0x%02X 0x%02X 0x%02X 0x%02X",
//                storedValue[0] & 0xFF,
//                storedValue[1] & 0xFF,
//                storedValue[2] & 0xFF,
//                storedValue[3] & 0xFF,
//                storedValue.length > 4 ? storedValue[4] & 0xFF : 0));

        // Extract version (first 4 bytes)
        int version = ((storedValue[0] & 0xFF) << 24) |
                ((storedValue[1] & 0xFF) << 16) |
                ((storedValue[2] & 0xFF) << 8) |
                (storedValue[3] & 0xFF);


        ByteString value = ByteString.copyFrom(storedValue, 4, storedValue.length - 4);



        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setValue(value)
                .setVersion(version)
                .build();
    }

    /**
     * Handle REMOVE
     */
    private synchronized KVResponse handleRemove(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY;

        ByteString key = request.getKey();
        int keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) {
            return ERROR_INVALID_KEY;
        }
        if (request.hasValue()) {
            return ERROR_INVALID_VALUE;
        }

        byte[] removed = store.remove(key);

        if (removed == null) {
            return ERROR_NON_EXISTENT;
        }

        long freedMemory = keySize + removed.length + 48;
        kvStoreMemoryUsed.addAndGet(-freedMemory);

        return SUCCESS;
    }

//    private KVResponse handleShutdown() {
//        System.err.println("[SHUTDOWN] Received at " + System.currentTimeMillis());
//        System.err.flush();
//
//        // Test if we can even spawn a thread
//        Thread testThread = new Thread(() -> {
//            System.err.println("[SHUTDOWN] Thread started!");
//            System.err.flush();
//
//            for (int i = 5; i > 0; i--) {
//                System.err.println("[SHUTDOWN] Exiting in " + i + "...");
//                System.err.flush();
//                try { Thread.sleep(200); } catch (Exception e) {}
//            }
//
//            System.err.println("[SHUTDOWN] Calling System.exit(0) NOW");
//            System.err.flush();
//            System.exit(0);
//
//            System.err.println("[SHUTDOWN] This should NEVER print!");
//            System.err.flush();
//        });
//        testThread.setDaemon(false);
//        testThread.start();
//
//        System.err.println("[SHUTDOWN] Thread spawned, returning SUCCESS");
//        System.err.flush();
//
//        return SUCCESS;
//    }

    private KVResponse handleShutdown() {
//        new Thread(() -> {
//            try {
//                if (handler != null) handler.stop();
//                if (epidemicMembership != null) epidemicMembership.stop();
//
//            } catch (Exception ignored) {}
//
//            Runtime.getRuntime().halt(0); // immediate termination
//        }).start();
//
//        return SUCCESS;
        System.exit(0);
        return SUCCESS;
    }

    private synchronized void handleWipeout() {
        store.clear();
        cache.clear();
        kvStoreMemoryUsed.set(0);
    }

    private KVResponse handleGetPID() {
        return KVResponse.newBuilder().setErrCode(0x00).setPid((int) PID).build();
    }

    // NEW: Updated to use hash ring
    private KVResponse handleGetMembershipCount() {
        int nodeCount = hashRing.getPhysicalNodeCount();
        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setMembershipCount(nodeCount)
                .build();
    }

    public int size() {
        return store.size();
    }

    //migration code

    public Map<ByteString, byte[]> getKeysInRanges(List<int[]> ranges) {
        HashFunction hf = Hashing.murmur3_32_fixed();
        Map<ByteString, byte[]> result = new HashMap<>();

        for (Map.Entry<ByteString, byte[]> entry : store.entrySet()) {
            int keyHash = hf.hashBytes(entry.getKey().toByteArray()).asInt();
            for (int[] range : ranges) {
                if (isInRange(keyHash, range[0], range[1])) {
                    result.put(entry.getKey(), entry.getValue());
                    break;
                }
            }
        }
        return result;
    }

    private boolean isInRange(int keyHash, int low, int high) {
        if (low <= high) {
            return keyHash >= low && keyHash <= high;
        } else {
            // wrap-around
            return keyHash >= low || keyHash <= high;
        }
    }

    public void bulkPut(Map<ByteString, byte[]> entries) {
        for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
            long newSize = entry.getKey().size() + entry.getValue().length + 48;
            store.putIfAbsent(entry.getKey(), entry.getValue());
            kvStoreMemoryUsed.addAndGet(newSize);
        }
    }

    public void removeKeys(Set<ByteString> keys) {
        for (ByteString key : keys) {
            byte[] removed = store.remove(key);
            if (removed != null) {
                long freed = key.size() + removed.length + 48;
                kvStoreMemoryUsed.addAndGet(-freed);
            }
        }
    }
}




