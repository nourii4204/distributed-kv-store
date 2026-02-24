package com.g7235289934.CPEN431.A7;

import java.util.zip.CRC32;

public class Utils {


    /**
     * Computes CRC32 checksum over messageID + payload concatenation.
     * Used for detecting message corruption in both requests and responses.
     *
     * @param requestId The 16-byte message ID
     * @param requestPayload The application-level payload bytes
     * @return CRC32 checksum value
     *
     * Note: AI assisted in writing this method
     */
    public static long getChecksum( byte[] requestId , byte[] requestPayload) {
        CRC32 crc = new CRC32();
        crc.update(requestId);
        crc.update(requestPayload);
        long checkSum = crc.getValue();
        return checkSum;
    }
}
