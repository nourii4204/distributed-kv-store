package com.s22834618.CPEN431.A7;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.HashMap;

/**
 * Key-Value Store - Application Layer
 * AI was used to help in writing this class
 */
public class KVStore {

    private static final int MAX_KEY_SIZE = 32;
    private static final int MAX_VALUE_SIZE = 10000;
    private static final long MAX_KVSTORE_MEMORY = 55 * 1024 * 1024;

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
    private static final byte[] ERROR_INTERNAL_FAILURE_BYTES = ERROR_INTERNAL_FAILURE.toByteArray();
    private static final byte[] ERROR_UNRECOGNIZED_BYTES = ERROR_UNRECOGNIZED.toByteArray();
    private static final byte[] SUCCESS_BYTES = SUCCESS.toByteArray();

    private final HashMap<ByteString, byte[]> store;
    private long kvStoreMemoryUsed = 0;
    private final RequestCache cache;

    private final long PID;
    private final ConsistentHashRing hashRing;
    private final String myAddress;

    public KVStore(RequestCache cache, long pid, ConsistentHashRing hashRing, String myAddress) {
        this.store = new HashMap<>(16000, 0.75f);
        this.cache = cache;
        this.PID = pid;
        this.hashRing = hashRing;
        this.myAddress = myAddress;
    }

    /**
     * Process request - handles both routing and execution
     * @param payload Raw KVRequest bytes
     * @return Raw KVResponse bytes
     */
    public byte[] processRequest(byte[] payload) {
        System.out.println("[KVStore] myAddress = '" + myAddress + "'");
        try {
            KVRequest request = KVRequest.parseFrom(payload);
            int command = request.getCommand();

            // Commands that are always local (no routing)
            if (command == 0x04 || // Shutdown
                    command == 0x05 || // Wipeout
                    command == 0x06 || // IsAlive
                    command == 0x07 || // GetPID
                    command == 0x08) { // GetMembershipCount

                return processLocalRequest(request, command);
            }

            // Commands that need routing: PUT/GET/REMOVE
            if (command == 0x01 || command == 0x02 || command == 0x03) {

                if (!request.hasKey()) {
                    return processLocalRequest(request, command);
                }

                // Check ownership
                ByteString key = request.getKey();
                String responsibleNode = hashRing.getResponsibleNode(key);

                if (responsibleNode.equals(myAddress)) {
                    // I own this key - process locally
                    return processLocalRequest(request, command);
                } else {
                    // Forward to responsible node
                    return forwardRequest(responsibleNode, payload);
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

    /**
     * Process request locally WITHOUT routing checks
     * This is called by NodeServer when receiving forwarded requests
     */
    public byte[] processLocalOnly(byte[] payload) {
        System.out.println("[KVStore.processLocalOnly] ===== CALLED =====");
        System.out.println("[KVStore.processLocalOnly] Payload length: " + payload.length);
        System.out.println("[KVStore.processLocalOnly] First 20 bytes: " +
                java.util.Arrays.toString(java.util.Arrays.copyOfRange(payload, 0, Math.min(20, payload.length))));

        try {
            System.out.println("[KVStore.processLocalOnly] Parsing protobuf...");
            KVRequest request = KVRequest.parseFrom(payload);

            System.out.println("[KVStore.processLocalOnly] Parsed successfully");
            System.out.println("[KVStore.processLocalOnly] Command: 0x" + Integer.toHexString(request.getCommand()));

            int command = request.getCommand();
            System.out.println("[KVStore.processLocalOnly] About to call processLocalRequest with command: " + command);

            byte[] result = processLocalRequest(request, command);

            System.out.println("[KVStore.processLocalOnly] Back from processLocalRequest, got: " +
                    (result == null ? "NULL" : result.length + " bytes"));

            if (result == null) {
                System.err.println("[KVStore.processLocalOnly] ERROR: Result is NULL!");
                return new byte[]{0}; // Return something non-empty for debugging
            }

            return result;

        } catch (Exception e) {
            System.err.println("[KVStore.processLocalOnly] ===== EXCEPTION =====");
            System.err.println("[KVStore.processLocalOnly] Exception type: " + e.getClass().getName());
            System.err.println("[KVStore.processLocalOnly] Message: " + e.getMessage());
            e.printStackTrace();
            return new byte[]{1, 2, 3}; // Return something non-empty for debugging
        }
    }

    /**
     * Process request locally (I own this key or special command)
     */
    private byte[] processLocalRequest(KVRequest request, int command) {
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

    /**
     * Forward request to another node via TCP
     */
    private  byte[] forwardRequest(String targetNode, byte[] payload) {
        try {
            System.out.println("[KVStore] Forwarding request to " + targetNode);

            // Simple protocol: just send raw KVRequest bytes, get raw KVResponse bytes
            byte[] response = NodeConnection.forwardRequest(targetNode, payload);

            return response;

        } catch (Exception e) {
            System.err.println("[KVStore] Forward failed: " + e.getMessage());
            return ERROR_INTERNAL_FAILURE_BYTES;
        }
    }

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

        if (keySize == 0 || keySize > MAX_KEY_SIZE) {
            return ERROR_INVALID_KEY;
        }
        if (valueSize > MAX_VALUE_SIZE) {
            return ERROR_INVALID_VALUE;
        }

        int version = request.hasVersion() ? request.getVersion() : 0;

        // Build byte array with version prepended
        byte[] storedValue = new byte[4 + valueSize];
        storedValue[0] = (byte) (version >>> 24);
        storedValue[1] = (byte) (version >>> 16);
        storedValue[2] = (byte) (version >>> 8);
        storedValue[3] = (byte) version;

        // Copy value after version
        value.copyTo(storedValue, 4);

        byte[] oldValue = store.get(key);
        boolean isNewKey = (oldValue == null);

        long newSize = keySize + storedValue.length + 48;

        if (isNewKey) {
            if (kvStoreMemoryUsed + newSize > MAX_KVSTORE_MEMORY) {
                return ERROR_OUT_OF_SPACE;
            }
            kvStoreMemoryUsed += newSize;
        } else {
            long oldSize = keySize + oldValue.length + 48;
            long delta = newSize - oldSize;
            if (delta > 0 && kvStoreMemoryUsed + delta > MAX_KVSTORE_MEMORY) {
                return ERROR_OUT_OF_SPACE;
            }
            kvStoreMemoryUsed += delta;
        }

        store.put(key, storedValue);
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
    private KVResponse handleRemove(KVRequest request) {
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
        kvStoreMemoryUsed -= freedMemory;

        return SUCCESS;
    }

    private KVResponse handleShutdown() {
        KVResponse response = SUCCESS;
        new Thread(() -> {
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            System.exit(0);
        }).start();
        return response;
    }

    private void handleWipeout() {
        store.clear();
        cache.clear();
        kvStoreMemoryUsed = 0;
    }

    private KVResponse handleGetPID() {
        return KVResponse.newBuilder().setErrCode(0x00).setPid((int) PID).build();
    }

    // NEW: Updated to use hash ring
    private KVResponse handleGetMembershipCount() {
        int nodeCount = hashRing.size();
        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setMembershipCount(nodeCount)
                .build();
    }

    public int size() {
        return store.size();
    }
}