package com.g23.distributedkv;

import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import com.google.protobuf.ByteString;
import com.google.protobuf.UnsafeByteOperations;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Key-Value Store - Application Layer
 *
 * Stored format: [8-byte timestamp (ms, big-endian) | 4-byte version | value bytes]
 *
 * Single write path:
 *   - RequestReplyHandler calls buildStoredValue() once to stamp the write
 *   - That same byte[] is sent to replicas AND stored locally via put()
 *   - replicaPut() is just a void wrapper around put() — identical logic
 *   - bulkPut() (migration) uses lwwPut() which compares timestamps before storing
 *
 */
public class KVStore {

    private static final int  MAX_KEY_SIZE       = 32;
    private static final int  MAX_VALUE_SIZE      = 10000;
    private static final long MAX_KVSTORE_MEMORY  = 44 * 1024 * 1024;

    // Stored format offsets
    private static final int TS_OFFSET      = 0;   // 8 bytes — wall-clock ms
    private static final int VERSION_OFFSET = 8;   // 4 bytes
    private static final int VALUE_OFFSET   = 12;  // remainder

    // Pre-built responses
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
            KVResponse.newBuilder().setErrCode(0x00).setPid(0).build();

    // Pre-serialized byte arrays
    public static final byte[] ERROR_INTERNAL_FAILURE_BYTES = ERROR_INTERNAL_FAILURE.toByteArray();
    public static final byte[] ERROR_UNRECOGNIZED_BYTES     = ERROR_UNRECOGNIZED.toByteArray();
    public static final byte[] SUCCESS_BYTES                = SUCCESS.toByteArray();
    public static final byte[] ERROR_NON_EXISTENT_BYTES     = ERROR_NON_EXISTENT.toByteArray();
    public static final byte[] ERROR_OUT_OF_SPACE_BYTES     = ERROR_OUT_OF_SPACE.toByteArray();
    public static final byte[] ERROR_INVALID_KEY_BYTES      = ERROR_INVALID_KEY.toByteArray();
    public static final byte[] ERROR_INVALID_VALUE_BYTES    = ERROR_INVALID_VALUE.toByteArray();

    private final ConcurrentHashMap<ByteString, byte[]> store;
    private final RequestCache cache;
    private final long PID;
    private final ConsistentHashRing hashRing;
    private final String myAddress;
    private final AtomicLong kvStoreMemoryUsed = new AtomicLong(0);

    private RequestReplyHandler handler;
    private EpidemicMembership epidemicMembership;

    public KVStore(RequestCache cache, long pid,
                   ConsistentHashRing hashRing, String myAddress) {
        this.store     = new ConcurrentHashMap<>(16000);
        this.cache     = cache;
        this.PID       = pid;
        this.hashRing  = hashRing;
        this.myAddress = myAddress;
    }

    public void setShutdownTargets(RequestReplyHandler handler,
                                   EpidemicMembership epidemicMembership) {
        this.handler            = handler;
        this.epidemicMembership = epidemicMembership;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Dispatch
    // NOTE: PUT (0x01) should NOT go through processLocalRequest on the normal
    // write path. RequestReplyHandler calls buildStoredValue() + put() directly
    // so coordinator and replicas store the exact same byte[].
    // processLocalRequest case 0x01 is kept only as a fallback.
    // ─────────────────────────────────────────────────────────────────────────

    public byte[] processLocalRequest(KVRequest request, int command) {
        switch (command) {
            case 0x01: return handlePutFromClient(request);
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

    // ─────────────────────────────────────────────────────────────────────────
    // Pre-flight helpers — called by RequestReplyHandler BEFORE replication
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Validate key/value sizes and check memory headroom.
     * Returns an error byte[] if invalid or out of space, null if OK.
     * Call this before buildStoredValue() to short-circuit early.
     */
    public byte[] validateAndCheckMemory(KVRequest request) {
        if (!request.hasKey())   return ERROR_INVALID_KEY_BYTES;
        if (!request.hasValue()) return ERROR_INVALID_VALUE_BYTES;

        int keySize   = request.getKey().size();
        int valueSize = request.getValue().size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE)  return ERROR_INVALID_KEY_BYTES;
        if (valueSize > MAX_VALUE_SIZE)               return ERROR_INVALID_VALUE_BYTES;

        long needed = keySize + (VALUE_OFFSET + valueSize) + 48L;
        if (kvStoreMemoryUsed.get() + needed > MAX_KVSTORE_MEMORY)
            return ERROR_OUT_OF_SPACE_BYTES;

        return null; // OK
    }

    /**
     * Stamp a client PUT request once. The returned byte[] is:
     *   1. Sent to all replicas via ReplicaManager
     *   2. Stored locally via put(key, storedValue)
     * This guarantees every copy in the ring has the same timestamp.
     */
    public byte[] buildStoredValue(KVRequest request) {
        return buildStoredBytes(
                System.currentTimeMillis(),
                request.hasVersion() ? request.getVersion() : 0,
                request.getValue().toByteArray());
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Core write path — single implementation used by all callers
    // ─────────────────────────────────────────────────────────────────────────

    /**
     * Store a pre-built storedValue [ts | version | value] for the given key.
     * No LWW check — this is the authoritative write from the coordinator.
     * Returns SUCCESS_BYTES or ERROR_OUT_OF_SPACE_BYTES.
     */
    public byte[] put(ByteString key, byte[] storedValue) {
        int  keySize = key.size();
        long newSize = keySize + storedValue.length + 48L;

        final boolean[] outOfSpace = {false};

        store.compute(key, (k, oldValue) -> {
            if (oldValue == null) {
                if (kvStoreMemoryUsed.get() + newSize > MAX_KVSTORE_MEMORY) {
                    outOfSpace[0] = true;
                    return null;
                }
                kvStoreMemoryUsed.addAndGet(newSize);
            } else {
                long oldSize = keySize + oldValue.length + 48L;
                long delta   = newSize - oldSize;
                if (delta > 0 && kvStoreMemoryUsed.get() + delta > MAX_KVSTORE_MEMORY) {
                    outOfSpace[0] = true;
                    return oldValue;
                }
                kvStoreMemoryUsed.addAndGet(delta);
            }
            return storedValue;
        });

        return outOfSpace[0] ? ERROR_OUT_OF_SPACE_BYTES : SUCCESS_BYTES;
    }

    /**
     * Replica fanout path — identical to put() but returns void.
     * Called by ReplicaManager.handleWrite() on backup nodes.
     * storedValue is the same byte[] the coordinator built and sent over UDP.
     */
    public void replicaPut(ByteString key, byte[] storedValue) {
        put(key, storedValue);
    }

    /**
     * Migration / recovery path — storedValue already has timestamp prefix.
     * Uses LWW: only overwrites if incoming timestamp is strictly newer.
     * Called by bulkPut() during node rejoin.
     */
    private void lwwPut(ByteString key, byte[] storedValue) {
        store.compute(key, (k, oldValue) -> {
            if (oldValue != null
                    && oldValue.length    >= VALUE_OFFSET
                    && storedValue.length >= VALUE_OFFSET
                    && readTimestamp(oldValue) >= readTimestamp(storedValue)) {
                return oldValue; // existing write is newer or equal — discard
            }
            long newSize = key.size() + storedValue.length + 48L;
            if (oldValue == null) {
                kvStoreMemoryUsed.addAndGet(newSize);
            } else {
                kvStoreMemoryUsed.addAndGet(newSize - (key.size() + oldValue.length + 48L));
            }
            return storedValue;
        });
    }

    // ─────────────────────────────────────────────────────────────────────────
    // GET / REMOVE / system commands
    // ─────────────────────────────────────────────────────────────────────────

    private byte[] handleGet(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY_BYTES;

        ByteString key     = request.getKey();
        int        keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) return ERROR_INVALID_KEY_BYTES;
        if (request.hasValue())                     return ERROR_INVALID_VALUE_BYTES;

        byte[] storedValue = store.get(key);
        if (storedValue == null) return ERROR_NON_EXISTENT_BYTES;

        int        version = readVersion(storedValue);
        ByteString value   = UnsafeByteOperations.unsafeWrap(
                storedValue, VALUE_OFFSET, storedValue.length - VALUE_OFFSET);

        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setValue(value)
                .setVersion(version)
                .build()
                .toByteArray();
    }

    private byte[] handleRemove(KVRequest request) {
        if (!request.hasKey()) return ERROR_INVALID_KEY_BYTES;

        ByteString key     = request.getKey();
        int        keySize = key.size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE) return ERROR_INVALID_KEY_BYTES;
        if (request.hasValue())                     return ERROR_INVALID_VALUE_BYTES;

        byte[] removed = store.remove(key);
        if (removed == null) return ERROR_NON_EXISTENT_BYTES;

        kvStoreMemoryUsed.addAndGet(-(keySize + removed.length + 48L));
        return SUCCESS_BYTES;
    }

    /**
     * Fallback PUT — only used when RequestReplyHandler hasn't pre-built
     * a storedValue (e.g. direct processLocalRequest calls in tests).
     * Stamps with current time independently — not safe for quorum consistency.
     */
    private byte[] handlePutFromClient(KVRequest request) {
        if (!request.hasKey())   return ERROR_INVALID_KEY_BYTES;
        if (!request.hasValue()) return ERROR_INVALID_VALUE_BYTES;

        int keySize   = request.getKey().size();
        int valueSize = request.getValue().size();

        if (keySize == 0 || keySize > MAX_KEY_SIZE)  return ERROR_INVALID_KEY_BYTES;
        if (valueSize > MAX_VALUE_SIZE)               return ERROR_INVALID_VALUE_BYTES;

        byte[] storedValue = buildStoredBytes(
                System.currentTimeMillis(),
                request.hasVersion() ? request.getVersion() : 0,
                request.getValue().toByteArray());

        return put(request.getKey(), storedValue);
    }

    private KVResponse handleShutdown() {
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

    private KVResponse handleGetMembershipCount() {
        return KVResponse.newBuilder()
                .setErrCode(0x00)
                .setMembershipCount(epidemicMembership.getMembershipCount())
                .build();
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Migration / replication helpers
    // ─────────────────────────────────────────────────────────────────────────

    public void bulkPut(Map<ByteString, byte[]> entries) {
        System.err.println("[BULK PUT] BEGIN entries=" + entries.size());
        for (Map.Entry<ByteString, byte[]> entry : entries.entrySet()) {
            lwwPut(entry.getKey(), entry.getValue());
        }
    }

    public void replicaDelete(ByteString key) {
        byte[] removed = store.remove(key);
        if (removed != null)
            kvStoreMemoryUsed.addAndGet(-(key.size() + removed.length + 48L));
    }

    public void removeKeys(Set<ByteString> keys) {
        for (ByteString key : keys) {
            byte[] removed = store.remove(key);
            if (removed != null)
                kvStoreMemoryUsed.addAndGet(-(key.size() + removed.length + 48L));
        }
    }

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

    public Map<ByteString, byte[]> getAllEntries() {
        return new HashMap<>(store);
    }

    public int size() {
        return store.size();
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Wire format helpers
    // ─────────────────────────────────────────────────────────────────────────

    /** Builds [8-byte ts | 4-byte version | value]. */
    public static byte[] buildStoredBytes(long ts, int version, byte[] valueBytes) {
        byte[] stored = new byte[VALUE_OFFSET + valueBytes.length];
        stored[0] = (byte)(ts >>> 56); stored[1] = (byte)(ts >>> 48);
        stored[2] = (byte)(ts >>> 40); stored[3] = (byte)(ts >>> 32);
        stored[4] = (byte)(ts >>> 24); stored[5] = (byte)(ts >>> 16);
        stored[6] = (byte)(ts >>>  8); stored[7] = (byte) ts;
        stored[8]  = (byte)(version >>> 24); stored[9]  = (byte)(version >>> 16);
        stored[10] = (byte)(version >>>  8); stored[11] = (byte) version;
        System.arraycopy(valueBytes, 0, stored, VALUE_OFFSET, valueBytes.length);
        return stored;
    }

    private static long readTimestamp(byte[] b) {
        return ((long)(b[0] & 0xFF) << 56) | ((long)(b[1] & 0xFF) << 48)
                | ((long)(b[2] & 0xFF) << 40) | ((long)(b[3] & 0xFF) << 32)
                | ((long)(b[4] & 0xFF) << 24) | ((long)(b[5] & 0xFF) << 16)
                | ((long)(b[6] & 0xFF) <<  8) |  (long)(b[7] & 0xFF);
    }

    private static int readVersion(byte[] b) {
        return ((b[8]  & 0xFF) << 24) | ((b[9]  & 0xFF) << 16)
                | ((b[10] & 0xFF) <<  8) |  (b[11] & 0xFF);
    }

    private static boolean isInRange(int keyHash, int low, int high) {
        return low <= high ? keyHash >= low && keyHash <= high
                : keyHash >= low || keyHash <= high;
    }
}
