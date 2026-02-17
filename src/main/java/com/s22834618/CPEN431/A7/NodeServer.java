package com.s22834618.CPEN431.A7;

import java.io.*;
import java.net.*;

public class NodeServer implements Runnable {

    private final int tcpPort;
    private final KVStore store;
    private ServerSocket serverSocket;
    private volatile boolean running = false;

    public NodeServer(int udpPort, KVStore store) {
        this.tcpPort = udpPort + 10000;
        this.store = store;
    }

    public void start() throws IOException {
        serverSocket = new ServerSocket(tcpPort);
        serverSocket.setReuseAddress(true);

        running = true;

        Thread serverThread = new Thread(this, "NodeServer-" + tcpPort);
        serverThread.setDaemon(true);
        serverThread.start();

        System.out.println("[NodeServer] TCP server started on port " + tcpPort);
    }

    @Override
    public void run() {
        while (running) {
            try {
                Socket clientSocket = serverSocket.accept();
                System.out.println("[NodeServer] Accepted TCP connection from " +
                        clientSocket.getInetAddress() + ":" + clientSocket.getPort());

                Thread handler = new Thread(() -> handleConnection(clientSocket));
                handler.setDaemon(true);
                handler.start();

            } catch (IOException e) {
                if (running) {
                    System.err.println("[NodeServer] Accept error: " + e.getMessage());
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        System.out.println("[NodeServer] ============ NEW CONNECTION ============");
        DataInputStream in = null;
        DataOutputStream out = null;

        try {
            socket.setSoTimeout(2000);

            in = new DataInputStream(socket.getInputStream());
            out = new DataOutputStream(socket.getOutputStream());

            System.out.println("[NodeServer] Streams created, reading length...");
            int requestLength = in.readInt();
            System.out.println("[NodeServer] Request length: " + requestLength);

            if (requestLength <= 0 || requestLength > 20000) {
                System.err.println("[NodeServer] INVALID LENGTH, aborting");
                return;
            }

            byte[] appPayload = new byte[requestLength];
            System.out.println("[NodeServer] Reading " + requestLength + " bytes...");
            in.readFully(appPayload);
            System.out.println("[NodeServer] Successfully read " + requestLength + " bytes");

            System.out.println("[NodeServer] Calling store.processLocalOnly()...");
            byte[] appResponse = store.processLocalOnly(appPayload);
            System.out.println("[NodeServer] Got response: " + appResponse.length + " bytes");

            if (appResponse == null) {
                System.err.println("[NodeServer] ERROR: Response is NULL!");
                appResponse = new byte[0];
            }

            if (appResponse.length == 0) {
                System.err.println("[NodeServer] ERROR: Response is EMPTY!");
            }

            System.out.println("[NodeServer] Writing response length: " + appResponse.length);
            out.writeInt(appResponse.length);

            System.out.println("[NodeServer] Writing response bytes...");
            out.write(appResponse);

            System.out.println("[NodeServer] Flushing...");
            out.flush();

            System.out.println("[NodeServer] ============ SUCCESS ============");

        } catch (Exception e) {
            System.err.println("[NodeServer] ============ EXCEPTION ============");
            System.err.println("[NodeServer] Exception: " + e.getClass().getName());
            System.err.println("[NodeServer] Message: " + e.getMessage());
            e.printStackTrace();
        } finally {
            try {
                if (out != null) {
                    System.out.println("[NodeServer] Closing output stream...");
                    out.close();
                }
                if (in != null) {
                    System.out.println("[NodeServer] Closing input stream...");
                    in.close();
                }
                System.out.println("[NodeServer] Closing socket...");
                socket.close();
                System.out.println("[NodeServer] ============ CONNECTION CLOSED ============");
            } catch (IOException e) {
                System.err.println("[NodeServer] Error closing: " + e.getMessage());
            }
        }
    }

    public void stop() {
        running = false;
        try {
            if (serverSocket != null) {
                serverSocket.close();
            }
        } catch (IOException ignored) {}
    }

    public static int getTcpPort(int udpPort) {
        return udpPort + 10000;
    }
}