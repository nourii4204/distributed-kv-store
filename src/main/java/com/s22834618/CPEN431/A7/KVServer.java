package com.s22834618.CPEN431.A7;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.DatagramSocket;
import java.util.ArrayList;
import java.util.List;

public class KVServer {
    private static EpidemicMembership epidemic;


    public static void main(String[] args) {

        // port + my-address + nodes-file
        if (args.length < 3) {
            System.err.println("Usage: java KVServer <port> <my-address> <nodes-file>");
            System.err.println("Example: java KVServer 5000 localhost:5000 nodes.txt");
            System.exit(1);
        }

        int port = Integer.parseInt(args[0]);
        String myAddress = args[1];      // NEW: "localhost:5000"
        String nodesFile = args[2];      // NEW: "nodes.txt"

        try {

            //get PID now and pass it to the KV store
            long pid = ProcessHandle.current().pid();

            // Create UDP socket
            DatagramSocket socket = new DatagramSocket(port);

            //Create and bootstrap hash ring
            ConsistentHashRing hashRing = new ConsistentHashRing();
            List<String> nodes = readNodesFile(nodesFile);
            for (String node : nodes) {
                hashRing.addNode(node);
            }
            System.out.println("[KVServer] Bootstrapped with " + nodes.size() + " nodes");

            RequestCache requestCache = new RequestCache();

            KVStore store = new KVStore(requestCache, pid, hashRing , myAddress);


            // Pass hashRing and myAddress to handler for routing
            RequestReplyHandler handler = new RequestReplyHandler(
                    socket, requestCache, store, hashRing
            );

            // START TCP SERVER for receiving forwarded requests from other nodes
            NodeServer nodeServer = new NodeServer(port, store);
            nodeServer.start();

            try {
                epidemic = new EpidemicMembership(myAddress, nodes, hashRing, port);
                epidemic.start();
                System.out.println("[KVServer] Epidemic protocol started");
            } catch (IOException e) {
                System.err.println("[KVServer] Failed to start epidemic: " + e.getMessage());
                System.exit(1);
            }

            store.setShutdownTargets(handler, nodeServer, epidemic);

            // Start handling requests
            handler.start();

        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

    // NEW: Helper to read nodes.txt
    private static List<String> readNodesFile(String filepath) throws Exception {
        List<String> nodes = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new FileReader(filepath))) {
            String line;
            while ((line = reader.readLine()) != null) {
                line = line.trim();
                if (!line.isEmpty() && !line.startsWith("#")) {
                    nodes.add(line);
                }
            }
        }
        return nodes;
    }
}