package com.s22834618.CPEN431.A7;

import java.io.*;
import java.net.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;

public class NodeServer implements Runnable {

    private final int tcpPort;
    private final KVStore store;
    private ServerSocket serverSocket;
    private volatile boolean running = false;

    // Fixed pool of 32 threads ready to handle connections
    private final ExecutorService threadPool = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().factory()
    );

    // Semaphore to limit concurrent connections to 32
    private final Semaphore connectionLimit = new Semaphore(32);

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

                // Submit to thread pool instead of creating new thread!
                threadPool.submit(() -> {
                    try {
                        // Acquire permit (blocks if 32 already running)
                        connectionLimit.acquire();
                        try {
                            handleConnection(clientSocket);
                        } finally {
                            connectionLimit.release();  // Always release
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });

            } catch (IOException e) {
                if (running) {
                    System.err.println("[NodeServer] Accept error: " + e.getMessage());
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try {
            socket.setSoTimeout(5000);  // Increase timeout too

            DataInputStream in = new DataInputStream(socket.getInputStream());
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());

            int requestLength = in.readInt();
            if (requestLength <= 0 || requestLength > 20000) return;

            byte[] appPayload = new byte[requestLength];
            in.readFully(appPayload);

            byte[] appResponse = store.processLocalOnly(appPayload);
//            if (appResponse == null) appResponse = ERROR_INTERNAL_FAILURE_BYTES;

            out.writeInt(appResponse.length);
            out.write(appResponse);
            out.flush();

        } catch (Exception e) {
            // Silent fail under load
        } finally {
            try { socket.close(); } catch (IOException ignored) {}
        }
    }

    public void stop() {
        running = false;
        threadPool.shutdownNow();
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