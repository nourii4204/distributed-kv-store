package com.g23.CPEN431.A11;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.ResponseCache;
import java.util.ArrayList;
import java.util.List;

public class KVServer {
    private static EpidemicMembership epidemic;

    public static void main(String[] args) {
        int port = -1;
        String myAddress = null;
        String nodesFile = null;
        int index = -1;

        // Parse arguments - support both styles
        if (args.length >= 3 && !args[0].startsWith("--")) {
            // Old style: <port> <address> <nodesFile>
            port = Integer.parseInt(args[0]);
            myAddress = args[1];
            nodesFile = args[2];
        } else {
            // New style: --servers-list <file> --index <index>
            for (int i = 0; i < args.length; i++) {
                if (args[i].equals("--servers-list") && i + 1 < args.length) {
                    nodesFile = args[i + 1];
                    i++;
                } else if (args[i].equals("--index") && i + 1 < args.length) {
                    index = Integer.parseInt(args[i + 1]);
                    i++;
                }
            }

            if (nodesFile == null || index == -1) {
                System.err.println("Usage:");
                System.err.println("  Style 1: java KVServer <port> <my-address> <nodes-file>");
                System.err.println("  Style 2: java KVServer --servers-list <nodes-file> --index <index>");
                System.exit(1);
            }
        }

        try {
            // Read all nodes from file
            List<String> nodes = readNodesFile(nodesFile);

            // If using new style, derive port and address from index
            if (myAddress == null) {
                if (index < 0 || index >= nodes.size()) {
                    System.err.println("Error: index " + index + " out of range (0-" + (nodes.size() - 1) + ")");
                    System.exit(1);
                }
                myAddress = nodes.get(index);
                port = Integer.parseInt(myAddress.split(":")[1]);
            }

//            System.out.println("[KVServer] Starting on " + myAddress + " (port " + port + ")");

            // Get PID and pass it to the KV store
            long pid = ProcessHandle.current().pid();




            // Create and bootstrap hash ring
            ConsistentHashRing hashRing = new ConsistentHashRing(myAddress);
            for (String node : nodes) {
                hashRing.addNode(node);
            }
//            System.out.println("[KVServer] Bootstrapped with " + nodes.size() + " nodes");

            RequestCache requestCache = new RequestCache();


            KVStore store = new KVStore(requestCache, pid, hashRing, myAddress);
            ReplicaManager replicaManager = new ReplicaManager(port, store);
            replicaManager.start();

                    // Pass hashRing and myAddress to handler for routing


            MigrationManager migrationManager = new MigrationManager(myAddress, port, store);
            migrationManager.start();

//            // START TCP SERVER for receiving forwarded requests from other nodes
//            NodeServer nodeServer = new NodeServer(port, store);
//            nodeServer.start();

            System.err.println("[KVServer] Before epidemic");
            try {
                epidemic = new EpidemicMembership(myAddress, nodes, hashRing, port, store, migrationManager);
                System.err.println("[KVServer] Epidemic created");
                epidemic.start();
                System.err.println("[KVServer] Epidemic started");
            } catch (IOException e) {
                e.printStackTrace();
                System.err.println("[KVServer] Failed: " + e);
                System.exit(1);
            } catch (Throwable e) {
                e.printStackTrace();
                System.err.println("[KVServer] Throwable: " + e);
                System.exit(1);
            }
            System.err.println("[KVServer] After epidemic");

            RequestReplyHandler handler = new RequestReplyHandler(
                    requestCache, store, hashRing, myAddress, replicaManager,epidemic
                    );

            store.setShutdownTargets(handler, epidemic);

            System.err.println("[KVServer] After storing");



            // Start handling requests
            handler.start();

            Thread.currentThread().join();

        } catch (Exception e) {
            e.printStackTrace();
            System.exit(1);
        }
    }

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