//package com.s22834618.CPEN431.A7;
//
//import java.io.*;
//import java.net.*;
//
//public class NodeConnection {
//
//    private static final int UDP_TIMEOUT_MS = 20000;  // 20 seconds
//
//    private NodeConnection() {}
//
//    /**
//     * Forward request to another node via UDP (not TCP!)
//     * targetAddress format: "172.31.3.10:12004"
//     */
//    public static byte[] forwardRequest(String targetAddress, byte[] appPayload) throws IOException {
//        IOException lastException = null;
//
//        for (int attempt = 0; attempt < 3; attempt++) {
//            DatagramSocket socket = null;
//
//            if (attempt > 0) {
//                try { Thread.sleep(100 * attempt); }  // 100ms, 200ms, 300ms
//                catch (InterruptedException ie) {
//                    Thread.currentThread().interrupt();
//                    break;
//                }
//            }
//
//            try {
//                // Parse target address
//                String[] parts = targetAddress.split(":");
//                String host = parts[0];
//                int udpClientPort = Integer.parseInt(parts[1]);
//                int udpNodePort = udpClientPort + 20000;  // 12004 -> 32004
//
//                // Create UDP socket
//                socket = new DatagramSocket();
//                socket.setReceiveBufferSize(64 * 1024 * 1024);
//                socket.setSoTimeout(UDP_TIMEOUT_MS);
//
//                InetAddress targetHost = InetAddress.getByName(host);
//
//                // Send request to target node's NODE port
//                DatagramPacket sendPacket = new DatagramPacket(
//                        appPayload,
//                        appPayload.length,
//                        targetHost,
//                        udpNodePort
//                );
//                socket.send(sendPacket);
//
//                // Receive response
//                byte[] receiveBuffer = new byte[65536];
//                DatagramPacket receivePacket = new DatagramPacket(
//                        receiveBuffer,
//                        receiveBuffer.length
//                );
//                socket.receive(receivePacket);
//
//                // Extract response data
//                byte[] response = new byte[receivePacket.getLength()];
//                System.arraycopy(receivePacket.getData(), 0, response, 0, receivePacket.getLength());
//
//                return response;
//
//            } catch (IOException e) {
//                lastException = e;
//
//                // Retry once after brief delay
//                if (attempt == 0) {
//                    try { Thread.sleep(100); }
//                    catch (InterruptedException ie) {
//                        Thread.currentThread().interrupt();
//                        break;
//                    }
//                }
//            } finally {
//                if (socket != null) {
//                    socket.close();
//                }
//            }
//        }
//
//        throw lastException != null ? lastException :
//                new IOException("Failed to forward to " + targetAddress);
//    }
//}

package com.s22834618.CPEN431.A7;

import java.io.*;
import java.net.*;

public class NodeConnection {

    private static final int CONNECT_TIMEOUT_MS = 30000;
    private static final int READ_TIMEOUT_MS = 60000;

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