//package com.g23.CPEN431.A7;
//
//import java.util.HashMap;
//import java.util.Map;
//
//public class ConsistentHashRingTest {
//
//    public static void main(String[] args) {
//        System.out.println("=== Testing Consistent Hash Ring (MurmurHash3) ===\n");
//
//        test1_BasicOperations();
//        test2_KeyRouting();
//        test3_NodeFailure();
//        test4_Distribution();
//
//        System.out.println("\n=== All Tests Passed! ===");
//    }
//
//    private static void test1_BasicOperations() {
//        System.out.println("TEST 1: Basic Operations");
//        System.out.println("------------------------");
//
//        ConsistentHashRing ring = new ConsistentHashRing();
//
//        ring.addNode("localhost:5000");
//        ring.addNode("localhost:5001");
//        ring.addNode("localhost:5002");
//
//        assert ring.size() == 3 : "Expected 3 nodes";
//
////        ring.printRing();
//
//        System.out.println("✓ Test 1 Passed\n");
//    }
//
//    private static void test2_KeyRouting() {
//        System.out.println("TEST 2: Key Routing");
//        System.out.println("-------------------");
//
//        ConsistentHashRing ring = new ConsistentHashRing();
//        ring.addNode("localhost:5000");
//        ring.addNode("localhost:5001");
//        ring.addNode("localhost:5002");
//
//        String[] testKeys = {"key1", "key2", "key3", "user:123", "session:abc"};
//
//        for (String key : testKeys) {
//            String node = ring.getResponsibleNode(key);
//            assert node != null : "No node found for key: " + key;
//            System.out.println("  Key '" + key + "' routes to: " + node);
//        }
//
//        System.out.println("✓ Test 2 Passed\n");
//    }
//
//    private static void test3_NodeFailure() {
//        System.out.println("TEST 3: Node Failure & Rerouting");
//        System.out.println("---------------------------------");
//
//        ConsistentHashRing ring = new ConsistentHashRing();
//        ring.addNode("localhost:5000");
//        ring.addNode("localhost:5001");
//        ring.addNode("localhost:5002");
//
//        String testKey = "important-key";
//
//        String originalNode = ring.getResponsibleNode(testKey);
//        System.out.println("  Before failure: '" + testKey + "' -> " + originalNode);
//
//        ring.removeNode("localhost:5001");
//        System.out.println("  Removed node localhost:5001");
//
//        String newNode = ring.getResponsibleNode(testKey);
//        System.out.println("  After failure: '" + testKey + "' -> " + newNode);
//
//        assert newNode != null : "Key should still route to a node";
//        assert ring.size() == 2 : "Should have 2 nodes remaining";
//
//        ring.addNode("localhost:5001");
//        String restoredNode = ring.getResponsibleNode(testKey);
//        System.out.println("  After rejoin: '" + testKey + "' -> " + restoredNode);
//
//        System.out.println("✓ Test 3 Passed\n");
//    }
//
//    private static void test4_Distribution() {
//        System.out.println("TEST 4: Distribution Quality");
//        System.out.println("----------------------------");
//
//        ConsistentHashRing ring = new ConsistentHashRing();
//        ring.addNode("node1:5000");
//        ring.addNode("node2:5000");
//        ring.addNode("node3:5000");
//
//        Map<String, Integer> keyCount = new HashMap<>();
//        keyCount.put("node1:5000", 0);
//        keyCount.put("node2:5000", 0);
//        keyCount.put("node3:5000", 0);
//
//        // Test 10,000 keys
//        for (int i = 0; i < 10000; i++) {
//            String key = "key" + i;
//            String node = ring.getResponsibleNode(key);
//            keyCount.put(node, keyCount.get(node) + 1);
//        }
//
//        System.out.println("Key distribution across 10,000 keys:");
//        for (Map.Entry<String, Integer> entry : keyCount.entrySet()) {
//            double percentage = (entry.getValue() / 10000.0) * 100;
//            System.out.printf("  %s: %d keys (%.1f%%)%n",
//                    entry.getKey(),
//                    entry.getValue(),
//                    percentage);
//        }
//
//        // Check distribution is reasonable (25-40% per node for 3 nodes)
//        for (int count : keyCount.values()) {
//            assert count > 2500 && count < 4000 :
//                    "Distribution too skewed: " + count + " keys (expected 2500-4000)";
//        }
//
//        System.out.println("✓ Test 4 Passed (distribution is good)\n");
//    }
//}