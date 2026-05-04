import ca.NetSysLab.ProtocolBuffers.KeyValueRequest.KVRequest;
import ca.NetSysLab.ProtocolBuffers.KeyValueResponse.KVResponse;
import ca.NetSysLab.ProtocolBuffers.Message.Msg;
import com.g23.distributedkv.ConsistentHashRing;
import com.g23.distributedkv.Utils;
import com.google.protobuf.ByteString;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;

public class KeyLossProbe {

    private static final int NODE_COUNT = 40;
    private static final int BASE_PORT = 12000;
    private static final int REPLICATION_FACTOR = 4;
    private static final int SOCKET_TIMEOUT_MS = 3000;
    private static final int KEY_COUNT = 5000;
    private static final int VALUE_SIZE = 128;
    private static final int SAMPLE_ENTRYPOINTS = 8;
    private static final int SAMPLE_BAD_KEYS = 15;

    private record Expected(String key, byte[] value, List<String> originalReplicas) {}
    private record GetResult(int errCode, byte[] value, int version) {}

    public static void main(String[] args) throws Exception {
        List<String> nodes = buildNodes();
        String seedNode = nodes.getFirst();

        System.out.println("=== Key Loss Probe ===");
        System.out.println("Seed node: " + seedNode);
        System.out.println("Node count: " + nodes.size());

        wipeoutAll(nodes);
        Thread.sleep(5000);

        ConsistentHashRing ring = new ConsistentHashRing(seedNode);
        for (String node : nodes) {
            ring.addNode(node);
        }

        Map<String, Expected> expected = new LinkedHashMap<>();
        for (int i = 0; i < KEY_COUNT; i++) {
            String key = "probe-key-" + i;
            byte[] value = new byte[VALUE_SIZE];
            ThreadLocalRandom.current().nextBytes(value);

            int putErr = doPut(host(seedNode), port(seedNode), key, value, i);
            if (putErr != 0) {
                System.out.println("PUT failed during seed at key=" + key + " err=" + putErr);
                return;
            }

            expected.put(key, new Expected(
                    key,
                    value,
                    ring.getReplicaNodes(key.getBytes(StandardCharsets.UTF_8), REPLICATION_FACTOR)));
        }

        List<String> probes = nodes.subList(0, Math.min(SAMPLE_ENTRYPOINTS, nodes.size()));

        int clean = 0;
        int missingEverywhere = 0;
        int foundButWrong = 0;
        int inconsistentAcrossEntrypoints = 0;

        List<String> badSamples = new ArrayList<>();

        for (Expected e : expected.values()) {
            Map<String, GetResult> byNode = new LinkedHashMap<>();
            boolean anyFoundCorrect = false;
            boolean anyFoundWrong = false;
            boolean anyMissing = false;
            Set<String> resultShapes = new LinkedHashSet<>();

            for (String probe : probes) {
                GetResult result = doGet(host(probe), port(probe), e.key());
                byNode.put(probe, result);

                if (result.errCode() == 0 && Arrays.equals(result.value(), e.value())) {
                    anyFoundCorrect = true;
                    resultShapes.add("OK");
                } else if (result.errCode() == 0) {
                    anyFoundWrong = true;
                    resultShapes.add("WRONG");
                } else {
                    anyMissing = true;
                    resultShapes.add("ERR:" + result.errCode());
                }
            }

            if (resultShapes.size() > 1) {
                inconsistentAcrossEntrypoints++;
            }

            if (!anyFoundCorrect && !anyFoundWrong) {
                missingEverywhere++;
                if (badSamples.size() < SAMPLE_BAD_KEYS) {
                    badSamples.add(renderBadSample(e, byNode, "MISSING_EVERYWHERE"));
                }
            } else if (anyFoundWrong) {
                foundButWrong++;
                if (badSamples.size() < SAMPLE_BAD_KEYS) {
                    badSamples.add(renderBadSample(e, byNode, "FOUND_BUT_WRONG"));
                }
            } else if (anyMissing) {
                if (badSamples.size() < SAMPLE_BAD_KEYS) {
                    badSamples.add(renderBadSample(e, byNode, "INCONSISTENT_VISIBILITY"));
                }
            } else {
                clean++;
            }
        }

        System.out.println();
        System.out.println("=== Summary ===");
        System.out.println("Keys written: " + expected.size());
        System.out.println("Clean across sampled entrypoints: " + clean);
        System.out.println("Missing everywhere: " + missingEverywhere);
        System.out.println("Found but wrong value/version path: " + foundButWrong);
        System.out.println("Inconsistent across entrypoints: " + inconsistentAcrossEntrypoints);
        System.out.println();
        System.out.println("How to read this:");
        System.out.println("  Missing everywhere -> likely true loss / repair gap.");
        System.out.println("  Inconsistent across entrypoints -> likely read routing or membership divergence.");
        System.out.println("  Found but wrong -> stale/invalid replica contents.");
        System.out.println();
        System.out.println("Sample bad keys:");
        for (String sample : badSamples) {
            System.out.println(sample);
        }
    }

    private static String renderBadSample(Expected e, Map<String, GetResult> byNode, String kind) {
        StringBuilder sb = new StringBuilder();
        sb.append("  [").append(kind).append("] key=").append(e.key()).append('\n');
        sb.append("    originalReplicas=").append(e.originalReplicas()).append('\n');
        for (Map.Entry<String, GetResult> entry : byNode.entrySet()) {
            GetResult r = entry.getValue();
            sb.append("    ").append(entry.getKey()).append(" -> ");
            if (r.errCode() == 0) {
                sb.append("OK version=").append(r.version())
                        .append(" valueHash=").append(Arrays.hashCode(r.value()));
            } else {
                sb.append("err=").append(r.errCode());
            }
            sb.append('\n');
        }
        return sb.toString();
    }

    private static List<String> buildNodes() {
        List<String> nodes = new ArrayList<>(NODE_COUNT);
        for (int i = 0; i < NODE_COUNT; i++) {
            nodes.add("localhost:" + (BASE_PORT + i));
        }
        return nodes;
    }

    private static void wipeoutAll(List<String> nodes) throws Exception {
        for (String node : nodes) {
            doSimpleCommand(node, 0x05);
        }
    }

    private static int doSimpleCommand(String node, int command) throws Exception {
        byte[] payload = sendRequest(host(node), port(node), KVRequest.newBuilder()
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
        return new GetResult(
                response.getErrCode(),
                response.hasValue() ? response.getValue().toByteArray() : null,
                response.hasVersion() ? response.getVersion() : -1);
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
            socket.send(new DatagramPacket(requestBytes, requestBytes.length, InetAddress.getByName(host), port));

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

    private static String host(String node) {
        return node.split(":")[0];
    }

    private static int port(String node) {
        return Integer.parseInt(node.split(":")[1]);
    }
}
