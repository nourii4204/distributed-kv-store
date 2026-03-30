package com.g23.CPEN431.A11;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;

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
    private static final long MAX_KVSTORE_MEMORY = 44 * 1024 * 1024;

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
    public static final byte[] SUCCESS_BYTES = SUCCESS.toByteArray();
    public static final byte[] ERROR_NON_EXISTENT_BYTES = ERROR_NON_EXISTENT.toByteArray();
    public static final byte[] ERROR_OUT_OF_SPACE_BYTES = ERROR_OUT_OF_SPACE.toByteArray();
    public static final byte[] ERROR_INVALID_KEY_BYTES = ERROR_INVALID_KEY.toByteArray();
    public static final byte[] ERROR_INVALID_VALUE_BYTES = ERROR_INVALID_VALUE.toByteArray();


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


    /**
     * Process request locally (I own this key or special command)
     */
//    public byte[] processLocalRequest(KVRequest request, int command) {
//        switch (command) {
//            case 0x01:
//                return handlePut(request).toByteArray();  // ← Just return directly!
//
//            case 0x02:
//                return handleGet(request).toByteArray();
//
//            case 0x03:
//                return handleRemove(request).toByteArray();
//
//            case 0x04:
//                return handleShutdown().toByteArray();
//
//            case 0x05:
//                handleWipeout();
//                return KVResponse.newBuilder().setErrCode(0x00).build().toByteArray();
//
//            case 0x06:
//                return KVResponse.newBuilder().setErrCode(0x00).build().toByteArray();
//
//            case 0x07:
//                return handleGetPID().toByteArray();
//
//            case 0x08:
//                return handleGetMembershipCount().toByteArray();
//
//            default:
//                return KVResponse.newBuilder().setErrCode(0x05).build().toByteArray();
//        }
//    }

    public byte[] processLocalRequest(KVRequest request, int command) {
        switch (command) {
            case 0x01: return handlePut(request);
            case 0x02: return handleGet(request);
            case 0x03: return handleRemove(request);
            case 0x04: return handleShutdown().toByteArray();
            case 0x05: handleWipeout(); return SUCCESS_BYTES;
            case 0x06: return SUCCESS_BYTES;
            case 0x07: return handleGetPID().toByteArray();
            case 0x08: return handleGetMembershipCount().toByteArray();
            default:   return ERROR_UNRECOGNIZED_BYTES;
        }
    }



    /**
     * Handle PUT - prepend 4-byte version to value
     */
    private byte[] handlePut(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY_BYTES;
        if (!request.hasValue()) return ERROR_INVALID_VALUE_BYTES;

        ByteString key = request.getKey();
        ByteString value = request.getValue();
        int keySize = key.size();
        int valueSize = value.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) return ERROR_INVALID_KEY_BYTES;
        if (valueSize > MAX_VALUE_SIZE) return ERROR_INVALID_VALUE_BYTES;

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

        if (outOfSpace[0]) return ERROR_OUT_OF_SPACE_BYTES;
        return SUCCESS_BYTES;
    }

    /**
     * Handle GET - extract version and value with zero-copy optimization
     */
    private byte[] handleGet(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY_BYTES;

        ByteString key = request.getKey();
        int keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) {
            return ERROR_INVALID_KEY_BYTES;
        }
        if (request.hasValue()) {
            return ERROR_INVALID_VALUE_BYTES;
        }

        byte[] storedValue = store.get(key);

        if (storedValue == null) {
            return ERROR_NON_EXISTENT_BYTES;
        }



        // Extract version (first 4 bytes)
        int version = ((storedValue[0] & 0xFF) << 24) |
                ((storedValue[1] & 0xFF) << 16) |
                ((storedValue[2] & 0xFF) << 8) |
                (storedValue[3] & 0xFF);


//        ByteString value = ByteString.copyFrom(storedValue, 4, storedValue.length - 4);
        ByteString value = UnsafeByteOperations.unsafeWrap(storedValue, 4, storedValue.length - 4);



        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setValue(value)
                .setVersion(version)
                .build()
                .toByteArray();
    }

    /**
     * Handle REMOVE
     */
    private byte[] handleRemove(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY_BYTES;

        ByteString key = request.getKey();
        int keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) {
            return ERROR_INVALID_KEY_BYTES;
        }
        if (request.hasValue()) {
            return ERROR_INVALID_VALUE_BYTES;
        }

        byte[] removed = store.remove(key);

        if (removed == null) {
            return ERROR_NON_EXISTENT_BYTES;
        }

        long freedMemory = keySize + removed.length + 48;
        kvStoreMemoryUsed.addAndGet(-freedMemory);

        return SUCCESS_BYTES;
    }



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
        int nodeCount = epidemicMembership.getMembershipCount();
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


//public void bulkPut(Map<ByteString, byte[]> entries) {
//    for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
//        byte[] existing = store.putIfAbsent(entry.getKey(), entry.getValue());
//        if (existing == null) {
//            long newSize = entry.getKey().size() + entry.getValue().length + 48;
//            kvStoreMemoryUsed.addAndGet(newSize);
//        }
//    }
//}
public void bulkPut(Map<ByteString, byte[]> entries) {
    System.err.println("[BULK PUT] BEGIN ");
    for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
       replicaPut(entry.getKey(), entry.getValue());
//        if (existing == null) {
//            long newSize = entry.getKey().size() + entry.getValue().length + 48;
//            kvStoreMemoryUsed.addAndGet(newSize);
//        }
    }
}

//public void bulkPut(Map<ByteString, byte[]> entries) {
//    for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
//        ByteString key = entry.getKey();
//        byte[] incoming = entry.getValue();
//
//        store.compute(key, (k, existing) -> {
//            long newSize = key.size() + incoming.length + 48L;
//
//            if (existing == null) {
//                kvStoreMemoryUsed.addAndGet(newSize);
//            } else {
//                long oldSize = key.size() + existing.length + 48L;
//                kvStoreMemoryUsed.addAndGet(newSize - oldSize);
//            }
//
//            return incoming;
//        });
//    }
//}


    public void removeKeys(Set<ByteString> keys) {
        for (ByteString key : keys) {
            byte[] removed = store.remove(key);
            if (removed != null) {
                long freed = key.size() + removed.length + 48;
                kvStoreMemoryUsed.addAndGet(-freed);
            }
        }
    }

    public void replicaPut(ByteString key, byte[] value) {
        store.compute(key, (k, oldValue) -> {
            long newSize = key.size() + value.length + 48L;
            if (oldValue == null) {
                kvStoreMemoryUsed.addAndGet(newSize);
            } else {
                long oldSize = key.size() + oldValue.length + 48L;
                kvStoreMemoryUsed.addAndGet(newSize - oldSize);
            }
            return value;
        });
    }



    public void replicaDelete(ByteString key) {
        byte[] removed = store.remove(key);
        if (removed != null) {
            kvStoreMemoryUsed.addAndGet(-(key.size() + removed.length + 48));
        }
    }

    /**
     * Check if there is enough memory for a PUT without storing.
     * Returns ERROR_OUT_OF_SPACE_BYTES if not enough space, null if space available.
     */
    public byte[] checkMemory(KVRequest request) {
        int keySize   = request.getKey().size();
        int valueSize = request.getValue().size();
        long newSize  = keySize + (4 + valueSize) + 48;
        if (kvStoreMemoryUsed.get() + newSize > MAX_KVSTORE_MEMORY) {
            return ERROR_OUT_OF_SPACE_BYTES;
        }
        return null; // space available
    }

    /**
     * Build the raw stored bytes (4-byte version prefix + value) without storing.
     * This is what gets sent to replica nodes.
     */
    public byte[] buildStoredValue(KVRequest request) {
        int    version    = request.hasVersion() ? request.getVersion() : 0;
        byte[] valueBytes = request.getValue().toByteArray();
        byte[] stored     = new byte[4 + valueBytes.length];
        stored[0] = (byte) (version >>> 24);
        stored[1] = (byte) (version >>> 16);
        stored[2] = (byte) (version >>> 8);
        stored[3] = (byte) version;
        System.arraycopy(valueBytes, 0, stored, 4, valueBytes.length);
        return stored;
    }

    public Map<ByteString, byte[]> getAllEntries() {
        return new HashMap<>(store);  // snapshot copy
    }
}
