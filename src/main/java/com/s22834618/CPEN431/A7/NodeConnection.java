package com.s22834618.CPEN431.A7;

import java.io.*;
import java.net.*;

public class NodeConnection {

    private static final int CONNECT_TIMEOUT_MS = 1000;
    private static final int READ_TIMEOUT_MS = 2000;

    private NodeConnection() {}

    public static byte[] forwardRequest(String targetAddress, byte[] appPayload) throws IOException {
        IOException lastException = null;

        try {
            ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest testParse =
                    ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest.parseFrom(appPayload);
            System.out.println("  Valid KVRequest: command=0x" + Integer.toHexString(testParse.getCommand()));
        } catch (Exception e) {
            System.err.println("  ERROR: Not a valid KVRequest! " + e.getMessage());
        }

        for (int attempt = 0; attempt < 2; attempt++) {
            Socket socket = null;

            try {
                String[] parts = targetAddress.split(":");
                String host = parts[0];
                int udpPort = Integer.parseInt(parts[1]);
                int tcpPort = NodeServer.getTcpPort(udpPort);

                System.out.println("[NodeConnection] Connecting to " + host + ":" + tcpPort +
                        " (attempt " + (attempt + 1) + ")");

                socket = new Socket();
                socket.connect(new InetSocketAddress(host, tcpPort), CONNECT_TIMEOUT_MS);
                socket.setSoTimeout(READ_TIMEOUT_MS);

                System.out.println("[NodeConnection] Connected, sending " + appPayload.length + " bytes");

                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                out.writeInt(appPayload.length);
                out.write(appPayload);
                out.flush();

                System.out.println("[NodeConnection] Request sent, waiting for response...");

                DataInputStream in = new DataInputStream(socket.getInputStream());
                int responseLength = in.readInt();

                System.out.println("[NodeConnection] Response length: " + responseLength);

                if (responseLength <= 0 || responseLength > 20000) {
                    throw new IOException("Invalid response length: " + responseLength);
                }

                byte[] responseData = new byte[responseLength];
                in.readFully(responseData);

                System.out.println("[NodeConnection] Received " + responseLength + " bytes successfully");

                return responseData;

            } catch (IOException e) {
                lastException = e;
                System.err.println("[NodeConnection] Attempt " + (attempt + 1) +
                        " failed: " + e.getMessage());

                if (attempt == 0) {
                    try { Thread.sleep(100); }
                    catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            } finally {
                if (socket != null) {
                    try { socket.close(); }
                    catch (IOException ignored) {}
                }
            }
        }

        throw lastException != null ? lastException :
                new IOException("Failed to forward to " + targetAddress);
    }
}