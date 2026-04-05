import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.g23.CPEN431.A11.ConsistentHashRing;
import com.g23.CPEN431.A11.Utils;
import com.google.protobuf.ByteString;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

public class KeyLoss40Diagnose {

    private static final int NODE_COUNT = 40;
    private static final int BASE_PORT = 12000;
    private static final int REPLICATION_FACTOR = 4;
    private static final int SOCKET_TIMEOUT_MS = 3000;
    private static final int KEY_COUNT = 4000;
    private static final int VALUE_SIZE = 128;
    private static final int MEMBERSHIP_WAIT_MS = 70_000;
    private static final int POLL_INTERVAL_MS = 2_000;
    private static final int SAMPLE_ENTRYPOINTS = 6;
    private static final int SAMPLE_MISSING_KEYS = 12;

    private record PutRecord(String key, byte[] value, List<String> originalReplicas) {}
    private record GetResult(int errCode, byte[] value, int version) {}

    public static void main(String[] args) throws Exception {
        List<String> nodes = buildNodes(args);
        String entrypoint = firstAlive(nodes);
        if (entrypoint == null) {
            System.err.println("No alive nodes found.");
            return;
        }

        System.out.println("=== 40-Node Key Loss Diagnostic ===");
        System.out.println("Nodes: " + nodes.getFirst() + " .. " + nodes.getLast());
        System.out.println("Entrypoint: " + entrypoint);

        wipeoutAll(nodes);
        Thread.sleep(5_000);

        int membership = getMembershipCount(entrypoint);
        System.out.println("Initial membership count from " + entrypoint + ": " + membership);

        ConsistentHashRing ring = new ConsistentHashRing(nodes.getFirst());
        for (String node : nodes) {
            ring.addNode(node);
        }

        Map<String, PutRecord> records = seedKeys(entrypoint, ring);
        System.out.println("Seeded keys: " + records.size());

        int baselineMissing = countMissing(records, entrypoint);
        System.out.println("Baseline missing before churn: " + baselineMissing);
        if (baselineMissing > 0) {
            System.out.println("Baseline already has holes; stopping early.");
            return;
        }

        String deadNode = chooseBestDeadNode(records.values(), nodes);
        System.out.println("Chosen dead node: " + deadNode);

        if (!sendShutdown(deadNode)) {
            System.err.println("Failed to shutdown " + deadNode);
            return;
        }
        System.out.println("Shutdown sent to " + deadNode);

        List<String> survivors = nodes.stream()
                .filter(n -> !n.equals(deadNode))
                .collect(Collectors.toCollection(ArrayList::new));

        waitForMembership(survivors, NODE_COUNT - 1);
        ring.removeNode(deadNode);

        String survivorEntrypoint = firstAlive(survivors);
        if (survivorEntrypoint == null) {
            System.err.println("No survivors responding after shutdown.");
            return;
        }

        Map<String, PutRecord> missing = new LinkedHashMap<>();
        Map<String, String> chosenSenderByKey = new HashMap<>();
        Map<String, Integer> missingByChosenSender = new HashMap<>();
        List<String> inconsistentRouting = new ArrayList<>();

        for (PutRecord record : records.values()) {
            GetResult result = doGet(splitHost(survivorEntrypoint), splitPort(survivorEntrypoint), record.key());
            if (result.errCode != 0) {
                missing.put(record.key(), record);
                String chosenSender = chosenSender(record.originalReplicas(), deadNode);
                chosenSenderByKey.put(record.key(), chosenSender);
                missingByChosenSender.merge(chosenSender, 1, Integer::sum);
            }
        }

        List<String> sampleEntrypoints = survivors.stream().limit(SAMPLE_ENTRYPOINTS).toList();
        int sampled = 0;
        for (PutRecord record : missing.values()) {
            if (sampled++ >= SAMPLE_MISSING_KEYS) break;
            Set<Integer> seenErrs = new LinkedHashSet<>();
            for (String probe : sampleEntrypoints) {
                GetResult result = doGet(splitHost(probe), splitPort(probe), record.key());
                seenErrs.add(result.errCode());
            }
            if (seenErrs.size() > 1) {
                inconsistentRouting.add(record.key());
            }
        }

        List<Map.Entry<String, Integer>> senderRanking = missingByChosenSender.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue(Comparator.reverseOrder()))
                .toList();

        System.out.println();
        System.out.println("=== Summary ===");
        System.out.println("Keys tracked: " + records.size());
        System.out.println("Missing after " + deadNode + " shutdown: " + missing.size());
        System.out.println("Missing rate: " + pct(missing.size(), records.size()) + "%");
        System.out.println("Sampled keys with inconsistent results across entrypoints: "
                + inconsistentRouting.size() + "/" + Math.min(SAMPLE_MISSING_KEYS, missing.size()));

        System.out.println();
        System.out.println("Top missing-by-chosen-sender:");
        for (int i = 0; i < Math.min(8, senderRanking.size()); i++) {
            Map.Entry<String, Integer> entry = senderRanking.get(i);
            System.out.println("  " + entry.getKey() + " -> " + entry.getValue());
        }

        System.out.println();
        System.out.println("Sample missing keys:");
        int shown = 0;
        for (PutRecord record : missing.values()) {
            if (shown++ >= SAMPLE_MISSING_KEYS) break;
            String chosenSender = chosenSenderByKey.get(record.key());
            List<String> newReplicas = ring.getReplicaNodes(record.key().getBytes(StandardCharsets.UTF_8), REPLICATION_FACTOR);
            System.out.println("  key=" + record.key());
            System.out.println("    oldReplicas=" + record.originalReplicas());
            System.out.println("    newReplicas=" + newReplicas);
            System.out.println("    chosenSender=" + chosenSender);
        }
    }

    private static List<String> buildNodes(String[] args) {
        if (args.length > 0) {
            return Arrays.stream(args).toList();
        }
        List<String> nodes = new ArrayList<>(NODE_COUNT);
        for (int i = 0; i < NODE_COUNT; i++) {
            nodes.add("localhost:" + (BASE_PORT + i));
        }
        return nodes;
    }

    private static Map<String, PutRecord> seedKeys(String entrypoint, ConsistentHashRing ring) throws Exception {
        Map<String, PutRecord> records = new LinkedHashMap<>();
        String host = splitHost(entrypoint);
        int port = splitPort(entrypoint);

        for (int i = 0; i < KEY_COUNT; i++) {
            String key = "loss-key-" + i;
            byte[] value = new byte[VALUE_SIZE];
            ThreadLocalRandom.current().nextBytes(value);
            int err = doPut(host, port, key, value, i);
            if (err != 0) {
                throw new IllegalStateException("PUT failed for " + key + " err=" + err);
            }
            List<String> replicas = ring.getReplicaNodes(key.getBytes(StandardCharsets.UTF_8), REPLICATION_FACTOR);
            records.put(key, new PutRecord(key, value, replicas));
        }
        return records;
    }

    private static int countMissing(Map<String, PutRecord> records, String entrypoint) throws Exception {
        int missing = 0;
        String host = splitHost(entrypoint);
        int port = splitPort(entrypoint);
        for (PutRecord record : records.values()) {
            GetResult result = doGet(host, port, record.key());
            if (result.errCode != 0 || !Arrays.equals(result.value(), record.value())) {
                missing++;
            }
        }
        return missing;
    }

    private static String chooseBestDeadNode(Iterable<PutRecord> records, List<String> nodes) {
        Map<String, Integer> counts = new HashMap<>();
        for (String node : nodes) {
            counts.put(node, 0);
        }
        for (PutRecord record : records) {
            for (String replica : record.originalReplicas()) {
                counts.merge(replica, 1, Integer::sum);
            }
        }
        return counts.entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .orElseThrow()
                .getKey();
    }

    private static String chosenSender(List<String> oldReplicas, String deadNode) {
        for (String replica : oldReplicas) {
            if (!replica.equals(deadNode)) {
                return replica;
            }
        }
        return "<none>";
    }

    private static void wipeoutAll(List<String> nodes) throws Exception {
        for (String node : nodes) {
            if (isAlive(node)) {
                doSimpleCommand(node, 0x05);
            }
        }
    }

    private static void waitForMembership(List<String> survivors, int expectedCount) throws Exception {
        long deadline = System.currentTimeMillis() + MEMBERSHIP_WAIT_MS;
        while (System.currentTimeMillis() < deadline) {
            List<String> alive = survivors.stream().filter(KeyLoss40Diagnose::isAlive).toList();
            if (alive.isEmpty()) {
                Thread.sleep(POLL_INTERVAL_MS);
                continue;
            }

            boolean allMatch = true;
            for (String node : alive.stream().limit(5).toList()) {
                int count = getMembershipCount(node);
                if (count != expectedCount) {
                    allMatch = false;
                    break;
                }
            }
            if (allMatch) {
                System.out.println("Membership converged to " + expectedCount);
                return;
            }
            Thread.sleep(POLL_INTERVAL_MS);
        }
        System.out.println("Membership did not fully converge within timeout.");
    }

    private static boolean sendShutdown(String node) throws Exception {
        doSimpleCommand(node, 0x04);
        long deadline = System.currentTimeMillis() + 10_000;
        while (System.currentTimeMillis() < deadline) {
            if (!isAlive(node)) {
                return true;
            }
            Thread.sleep(250);
        }
        return false;
    }

    private static int getMembershipCount(String node) throws Exception {
        byte[] payload = sendRequest(splitHost(node), splitPort(node), KVRequest.newBuilder()
                .setCommand(0x08)
                .build()
                .toByteArray());
        if (payload == null) return -1;
        return KVResponse.parseFrom(payload).getMembershipCount();
    }

    private static boolean isAlive(String node) {
        try {
            return doSimpleCommand(node, 0x06) == 0;
        } catch (Exception e) {
            return false;
        }
    }

    private static int doSimpleCommand(String node, int command) throws Exception {
        byte[] payload = sendRequest(splitHost(node), splitPort(node), KVRequest.newBuilder()
                .setCommand(command)
                .build()
                .toByteArray());
        if (payload == null) return -1;
        return KVResponse.parseFrom(payload).getErrCode();
    }

    private static int doPut(String host, int port, String key, byte[] value, int version) throws Exception {
        byte[] payload = sendRequest(host, port, KVRequest.newBuilder()
                .setCommand(0x01)
                .setKey(ByteString.copyFromUtf8(key))
                .setValue(ByteString.copyFrom(value))
                .setVersion(version)
                .build()
                .toByteArray());
        if (payload == null) return -1;
        return KVResponse.parseFrom(payload).getErrCode();
    }

    private static GetResult doGet(String host, int port, String key) throws Exception {
        byte[] payload = sendRequest(host, port, KVRequest.newBuilder()
                .setCommand(0x02)
                .setKey(ByteString.copyFromUtf8(key))
                .build()
                .toByteArray());
        if (payload == null) {
            return new GetResult(-1, null, -1);
        }
        KVResponse response = KVResponse.parseFrom(payload);
        byte[] value = response.hasValue() ? response.getValue().toByteArray() : null;
        return new GetResult(response.getErrCode(), value, response.hasVersion() ? response.getVersion() : -1);
    }

    private static byte[] sendRequest(String host, int port, byte[] appPayload) throws Exception {
        try (DatagramSocket socket = new DatagramSocket()) {
            socket.setSoTimeout(SOCKET_TIMEOUT_MS);

            byte[] messageId = new byte[16];
            ThreadLocalRandom.current().nextBytes(messageId);

            Msg request = Msg.newBuilder()
                    .setMessageID(ByteString.copyFrom(messageId))
                    .setPayload(ByteString.copyFrom(appPayload))
                    .setCheckSum(Utils.getChecksum(messageId, appPayload))
                    .build();

            byte[] requestBytes = request.toByteArray();
            DatagramPacket packet = new DatagramPacket(
                    requestBytes, requestBytes.length, InetAddress.getByName(host), port);
            socket.send(packet);

            byte[] buffer = new byte[16000];
            DatagramPacket responsePacket = new DatagramPacket(buffer, buffer.length);
            socket.receive(responsePacket);

            byte[] responseData = Arrays.copyOf(responsePacket.getData(), responsePacket.getLength());
            Msg response = Msg.parseFrom(responseData);
            return response.getPayload().toByteArray();
        } catch (SocketTimeoutException e) {
            return null;
        }
    }

    private static String splitHost(String node) {
        return node.split(":")[0];
    }

    private static int splitPort(String node) {
        return Integer.parseInt(node.split(":")[1]);
    }

    private static String firstAlive(List<String> nodes) {
        for (String node : nodes) {
            if (isAlive(node)) {
                return node;
            }
        }
        return null;
    }

    private static String pct(int num, int den) {
        if (den == 0) return "0.00";
        return String.format("%.2f", (100.0 * num) / den);
    }
}
