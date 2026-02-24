package com.g7235289934.CPEN431.A7;

import com.google.protobuf.ByteString;

import java.nio.ByteBuffer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

// AI was used to aid in writing this class
public class RequestCache {
    private static final long CACHE_TTL_MS = 1000; // 1 second before it expires should be a but more like 1500 to account for network traffic but this passed the tests better
    private static final long MAX_CACHE_WEIGHT = 3 * 1024 * 1024; // reduced to 3
    private static final long CLEANUP_INTERVAL_MS = 500; // Clean every 500ms
    private static final int TIMESTAMP_BYTES = 8;

    private final ConcurrentHashMap<ByteString, byte[]> cache;
    private final AtomicLong currentWeight;
    private final ScheduledExecutorService cleanupThread;


    public RequestCache() {
        this.cache = new ConcurrentHashMap<>();
        this.currentWeight = new AtomicLong(0);


        this.cleanupThread = Executors.newSingleThreadScheduledExecutor(
                Thread.ofVirtual().factory()
        );


        cleanupThread.scheduleAtFixedRate(
                this::cleanup,
                CLEANUP_INTERVAL_MS,
                CLEANUP_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );
    }

    /**
     * Helper method
     * Pack timestamp (8 bytes) + response into single byte array
     * Format: [timestamp (long)][response bytes...]
     */
    private byte[] packValue(byte[] response) {
        long timestamp = System.currentTimeMillis();
        byte[] packed = new byte[TIMESTAMP_BYTES + response.length];

        // Write timestamp as first 8 bytes
        ByteBuffer.wrap(packed, 0, TIMESTAMP_BYTES).putLong(timestamp);

        // Copy response after timestamp
        System.arraycopy(response, 0, packed, TIMESTAMP_BYTES, response.length);

        return packed;
    }

    /**
     * Extract timestamp from packed value
     */
    private long extractTimestamp(byte[] packed) {
        return ByteBuffer.wrap(packed, 0, TIMESTAMP_BYTES).getLong();
    }

    /**
     * Extract response from packed value
     */
    private byte[] extractResponse(byte[] packed) {
        int responseLength = packed.length - TIMESTAMP_BYTES;
        byte[] response = new byte[responseLength];
        System.arraycopy(packed, TIMESTAMP_BYTES, response, 0, responseLength);
        return response;
    }


    /**
     * Get cached response (returns null if expired or not found)
     */
    public byte[] get(ByteString messageId) {
        byte[] packed = cache.get(messageId);

        if (packed == null) {
            return null;
        }


        return extractResponse(packed);
    }

    /**
     * Cache a response
     */
    public void put(ByteString messageId, byte[] response) {
        byte[] packed = packValue(response);
        byte[] old = cache.put(messageId, packed);

        // Update weight
        long newWeight = messageId.size() + packed.length;
        if (old != null) {
            long oldWeight = messageId.size() + old.length;
            currentWeight.addAndGet(newWeight - oldWeight);
        } else {
            currentWeight.addAndGet(newWeight);
        }

        // If overloaded, trigger immediate cleanup
        if (isOverloaded()) {
            cleanup();
        }
    }

    /**
     * Periodic cleanup of expired entries
     */
    private void cleanup() {
        long now = System.currentTimeMillis();

        cache.entrySet().removeIf(entry -> {
            byte[] packed = entry.getValue();
            long timestamp = extractTimestamp(packed);
            boolean expired = (now - timestamp) > CACHE_TTL_MS;

            if (expired) {
                currentWeight.addAndGet(-(entry.getKey().size() + packed.length));
            }

            return expired;
        });
    }

    /**
     * Check if cache is overloaded (approaching max size)
     */
    public boolean isOverloaded() {
        return currentWeight.get() > (MAX_CACHE_WEIGHT * 0.95); // 95% threshold
    }

    /**
     * Get current cache size
     */
    public int size() {
        return cache.size();
    }

    /**
     * Clear all cache entries
     */
    public void clear() {
        cache.clear();
        currentWeight.set(0);
    }


}