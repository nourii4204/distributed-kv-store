package com.s22834618.CPEN431.A7;

import java.io.*;
import java.net.*;

public class NodeConnection {

    private static final int CONNECT_TIMEOUT_MS = 3000;
    private static final int READ_TIMEOUT_MS = 5000;

    private NodeConnection() {}

    public static byte[] forwardRequest(String targetAddress, byte[] appPayload) throws IOException {
        IOException lastException = null;



        for (int attempt = 0; attempt < 3; attempt++) {
            Socket socket = null;

            try {
                String[] parts = targetAddress.split(":");
                String host = parts[0];
                int udpPort = Integer.parseInt(parts[1]);
                int tcpPort = NodeServer.getTcpPort(udpPort);



                socket = new Socket();
                socket.connect(new InetSocketAddress(host, tcpPort), CONNECT_TIMEOUT_MS);
                socket.setSoTimeout(READ_TIMEOUT_MS);


                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                out.writeInt(appPayload.length);
                out.write(appPayload);
                out.flush();



                DataInputStream in = new DataInputStream(socket.getInputStream());
                int responseLength = in.readInt();



                if (responseLength <= 0 || responseLength > 20000) {
                    throw new IOException("Invalid response length: " + responseLength);
                }

                byte[] responseData = new byte[responseLength];
                in.readFully(responseData);



                return responseData;

            } catch (IOException e) {
                lastException = e;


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