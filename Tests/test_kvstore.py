#!/usr/bin/env python3
"""
Distributed KV Store - KV Store Test Suite
Tests: basic ops, node failure, node rejoin, stale data correctness

Usage:
    python3 test_kvstore.py --jar target/A11-1.0-SNAPSHOT-jar-with-dependencies.jar --nodes 5
    python3 test_kvstore.py --jar target/A11-1.0-SNAPSHOT-jar-with-dependencies.jar --nodes 40

Requirements:
    pip install protobuf

Place this file + the 3 pb2 files in the same directory as pom.xml.
Build first: mvn package -DskipTests
"""

import argparse
import os
import random
import signal
import socket
import struct
import subprocess
import sys
import time
import zlib
from dataclasses import dataclass, field
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kv_request_pb2
import kv_response_pb2
import msg_pb2

# ── Command codes ─────────────────────────────────────────────────────────────
CMD_PUT        = 0x01
CMD_GET        = 0x02
CMD_DELETE     = 0x03
CMD_WIPEOUT    = 0x04
CMD_IS_ALIVE   = 0x05
CMD_MEMBERSHIP = 0x06

# ── Error codes ───────────────────────────────────────────────────────────────
ERR_OK       = 0x00
ERR_NO_KEY   = 0x01
ERR_NO_MEM   = 0x02
ERR_OVERLOAD = 0x03
ERR_INTERNAL = 0x04

# ── Colors ────────────────────────────────────────────────────────────────────
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
RESET  = "\033[0m"
BOLD   = "\033[1m"

def ok(msg):     print(f"  {GREEN}✓{RESET} {msg}")
def fail(msg):   print(f"  {RED}✗{RESET} {msg}")
def info(msg):   print(f"  {BLUE}→{RESET} {msg}")
def warn(msg):   print(f"  {YELLOW}!{RESET} {msg}")
def header(msg): print(f"\n{BOLD}{BLUE}{'─'*60}{RESET}\n{BOLD}  {msg}{RESET}\n{BOLD}{BLUE}{'─'*60}{RESET}")


# ── Client ────────────────────────────────────────────────────────────────────

class KVClient:
    def __init__(self, host: str, port: int, timeout: float = 3.0, retries: int = 5):
        self.host    = host
        self.port    = port
        self.timeout = timeout
        self.retries = retries
        self.sock    = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(timeout)

    def _make_msg_id(self) -> bytes:
        try:
            ip_bytes = socket.inet_aton(socket.gethostbyname(socket.gethostname()))
        except Exception:
            ip_bytes = b'\x7f\x00\x00\x01'
        port_bytes = struct.pack('>H', random.randint(1024, 65535))
        rand_bytes = struct.pack('>H', random.randint(0, 65535))
        time_bytes = struct.pack('>Q', int(time.time() * 1000))
        return ip_bytes + port_bytes + rand_bytes + time_bytes

    def _checksum(self, data: bytes) -> int:
        return zlib.crc32(data) & 0xFFFFFFFFFFFFFFFF

    def _send(self, request):
        payload  = request.SerializeToString()
        msg_id   = self._make_msg_id()
        checksum = self._checksum(msg_id + payload)

        msg           = msg_pb2.Msg()
        msg.messageID = msg_id
        msg.payload   = payload
        msg.checkSum  = checksum
        wire = msg.SerializeToString()

        # NO length prefix - send raw protobuf bytes directly
        packet = wire

        wait = 0.1
        for _ in range(self.retries):
            try:
                self.sock.sendto(packet, (self.host, self.port))
                data, _ = self.sock.recvfrom(65536)

                # NO length prefix stripping - parse raw bytes directly
                resp_msg = msg_pb2.Msg()
                resp_msg.ParseFromString(data)

                resp = kv_response_pb2.KVResponse()
                resp.ParseFromString(resp_msg.payload)

                if resp.errCode == ERR_OVERLOAD and resp.HasField('overloadWaitTime'):
                    time.sleep(resp.overloadWaitTime / 1000.0 + 0.1)
                    continue

                return resp

            except socket.timeout:
                wait = min(wait * 2, 2.0)
                time.sleep(wait)
            except Exception:
                wait = min(wait * 2, 2.0)
                time.sleep(wait)

        return None
    def put(self, key: bytes, value: bytes, version: int = 1):
        return self._send(kv_request_pb2.KVRequest(command=CMD_PUT, key=key, value=value, version=version))

    def get(self, key: bytes):
        return self._send(kv_request_pb2.KVRequest(command=CMD_GET, key=key))

    def delete(self, key: bytes):
        return self._send(kv_request_pb2.KVRequest(command=CMD_DELETE, key=key))

    def wipeout(self):
        return self._send(kv_request_pb2.KVRequest(command=CMD_WIPEOUT))

    def is_alive(self) -> bool:
        resp = self._send(kv_request_pb2.KVRequest(command=CMD_IS_ALIVE))
        return resp is not None and resp.errCode == ERR_OK

    def membership_count(self) -> int:
        resp = self._send(kv_request_pb2.KVRequest(command=CMD_MEMBERSHIP))
        if resp and resp.HasField('membershipCount'):
            return resp.membershipCount
        return -1

    def close(self):
        self.sock.close()


# ── Node manager ──────────────────────────────────────────────────────────────

@dataclass
class NodeProcess:
    node_id:   int
    host:      str
    port:      int
    process:   Optional[subprocess.Popen] = None
    pid:       Optional[int] = None
    suspended: bool = False


class Cluster:
    BASE_PORT = 12000

    def __init__(self, jar_path: str, num_nodes: int, host: str = "127.0.0.1"):
        self.jar_path   = jar_path
        self.num_nodes  = num_nodes
        self.host       = host
        self.nodes_file = None
        self.nodes: list[NodeProcess] = []
        for i in range(num_nodes):
            self.nodes.append(NodeProcess(node_id=i, host=host, port=self.BASE_PORT + i))

    def _write_nodes_file(self):
        self.nodes_file = "/tmp/kvnodes.txt"
        with open(self.nodes_file, "w") as f:
            for n in self.nodes:
                f.write(f"{n.host}:{n.port}\n")

    def start_node(self, node: NodeProcess):
        cmd = [
            "java",
            "-Xmx64m",
            "--enable-preview",          # needed for virtual threads on Java 21
            "-jar", self.jar_path,
            str(node.port),              # <port>
            f"{node.host}:{node.port}",  # <my-address>
            self.nodes_file,             # <nodes-file>
        ]
        log = open(f"/tmp/node_{node.port}.log", "w")
        node.process = subprocess.Popen(cmd, stdout=log, stderr=log)
        node.pid = node.process.pid
        node.suspended = False

    def start_all(self):
        self._write_nodes_file()
        info(f"Starting {self.num_nodes} nodes (logs: /tmp/node_1200*.log)...")
        for node in self.nodes:
            self.start_node(node)
            time.sleep(0.1)

    def stop_all(self):
        for node in self.nodes:
            self._stop(node)

    def _stop(self, node: NodeProcess):
        if node.suspended:
            try:
                os.kill(node.pid, signal.SIGCONT)
            except Exception:
                pass
            node.suspended = False
        if node.process:
            try:
                node.process.terminate()
                node.process.wait(timeout=3)
            except Exception:
                try:
                    node.process.kill()
                except Exception:
                    pass
            node.process = None
            node.pid = None

    def suspend_node(self, node_id: int):
        node = self.nodes[node_id]
        if node.pid and not node.suspended:
            os.kill(node.pid, signal.SIGSTOP)
            node.suspended = True
            info(f"Suspended node {node_id} (port {node.port}, pid {node.pid})")

    def resume_node(self, node_id: int):
        node = self.nodes[node_id]
        if node.pid and node.suspended:
            os.kill(node.pid, signal.SIGCONT)
            node.suspended = False
            info(f"Resumed  node {node_id} (port {node.port}, pid {node.pid})")

    def client(self, node_id: int, timeout: float = 5.0) -> KVClient:
        n = self.nodes[node_id]
        return KVClient(n.host, n.port, timeout=timeout)

    def any_alive_client(self, timeout: float = 5.0) -> KVClient:
        for n in self.nodes:
            if not n.suspended and n.process:
                return KVClient(n.host, n.port, timeout=timeout)
        raise RuntimeError("No alive nodes")

    def wait_for_cluster(self, expected: int, timeout: float = 60.0, poll: float = 2.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                c = self.any_alive_client()
                cnt = c.membership_count()
                c.close()
                if cnt == expected:
                    return True
            except Exception:
                pass
            time.sleep(poll)
        return False

    def wait_for_nodes_up(self, timeout: float = 50.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_up = True
            for n in self.nodes:
                if n.suspended or not n.process:
                    continue
                c = KVClient(n.host, n.port, timeout=1.0, retries=1)
                if not c.is_alive():
                    all_up = False
                    c.close()
                    break
                c.close()
            if all_up:
                return True
            time.sleep(1.0)
        return False

    def alive_count(self) -> int:
        return sum(1 for n in self.nodes if not n.suspended and n.process)


# ── Test harness ──────────────────────────────────────────────────────────────

@dataclass
class TestResult:
    name:   str
    passed: int = 0
    failed: int = 0
    errors: list = field(default_factory=list)

    def add_pass(self): self.passed += 1
    def add_fail(self, msg: str):
        self.failed += 1
        self.errors.append(msg)

    @property
    def ok(self): return self.failed == 0


class TestSuite:
    def __init__(self, cluster: Cluster):
        self.cluster = cluster
        self.results: list[TestResult] = []

    def _assert(self, r: TestResult, cond: bool, msg_pass: str, msg_fail: str):
        if cond:
            r.add_pass(); ok(msg_pass)
        else:
            r.add_fail(msg_fail); fail(msg_fail)

    # ── TEST 1: Basic PUT / GET / DELETE ──────────────────────────────────────

    def test_basic_ops(self) -> TestResult:
        header("TEST 1: Basic PUT / GET / DELETE")
        r = TestResult("basic_ops")
        c = self.cluster.any_alive_client()

        resp = c.put(b"hello", b"world")
        self._assert(r, resp is not None and resp.errCode == ERR_OK,
                     "PUT hello=world succeeded", f"PUT failed: {resp}")

        resp = c.get(b"hello")
        self._assert(r, resp is not None and resp.errCode == ERR_OK and resp.value == b"world",
                     "GET hello returned 'world'", f"GET failed or wrong value: {resp}")

        resp = c.delete(b"hello")
        self._assert(r, resp is not None and resp.errCode == ERR_OK,
                     "DELETE hello succeeded", f"DELETE failed: {resp}")

        resp = c.get(b"hello")
        self._assert(r, resp is not None and resp.errCode == ERR_NO_KEY,
                     "GET after DELETE → ERR_NO_KEY", f"Expected ERR_NO_KEY, got: {resp}")

        resp = c.get(b"nonexistent_xyz_123")
        self._assert(r, resp is not None and resp.errCode == ERR_NO_KEY,
                     "GET missing key → ERR_NO_KEY", f"Expected ERR_NO_KEY, got: {resp}")

        c.close()
        self.results.append(r)
        return r

    # ── TEST 2: Bulk PUT / GET ────────────────────────────────────────────────

    def test_bulk_put_get(self, num_keys: int = 200):
        header(f"TEST 2: Bulk PUT/GET ({num_keys} keys)")
        r = TestResult("bulk_put_get")
        c = self.cluster.any_alive_client()

        store = {}
        info(f"Writing {num_keys} keys...")
        for i in range(num_keys):
            key   = f"bulk_key_{i:04d}".encode()
            value = f"bulk_val_{i:04d}_{random.randint(0, 999999)}".encode()
            resp  = c.put(key, value)
            if resp and resp.errCode == ERR_OK:
                store[key] = value
            else:
                r.add_fail(f"PUT bulk_key_{i} failed: {resp}")

        info(f"Wrote {len(store)}/{num_keys} keys")

        missing = wrong = 0
        info(f"Reading back {len(store)} keys...")
        for key, expected in store.items():
            resp = c.get(key)
            if resp is None or resp.errCode != ERR_OK:
                missing += 1
            elif resp.value != expected:
                wrong += 1

        self._assert(r, missing == 0,
                     f"All {len(store)} keys found", f"{missing} keys missing")
        self._assert(r, wrong == 0,
                     "All values correct", f"{wrong} values wrong")

        c.close()
        self.results.append(r)
        return r, store

    # ── TEST 3: Writes during node failure ────────────────────────────────────

    def test_write_during_failure(self, kill_node_id: int = 1, num_keys: int = 100):
        header(f"TEST 3: PUT/GET with node {kill_node_id} suspended")
        r = TestResult("write_during_failure")

        self.cluster.suspend_node(kill_node_id)
        time.sleep(3)

        entry = 0 if kill_node_id != 0 else 2
        c = self.cluster.client(entry)

        store = {}
        info(f"Writing {num_keys} keys with node {kill_node_id} down...")
        for i in range(num_keys):
            key  = f"failure_key_{i:04d}".encode()
            val  = f"failure_val_{i:04d}".encode()
            resp = c.put(key, val)
            if resp and resp.errCode == ERR_OK:
                store[key] = val

        self._assert(r, len(store) >= num_keys * 0.95,
                     f">=95% writes succeeded with node down ({len(store)}/{num_keys})",
                     f"Too many failures: {len(store)}/{num_keys}")

        missing = sum(1 for key, val in store.items()
                      if (resp := c.get(key)) is None
                      or resp.errCode != ERR_OK
                      or resp.value != val)
        self._assert(r, missing == 0,
                     f"All {len(store)} keys readable with node down",
                     f"{missing} keys unreadable with node down")

        c.close()
        self.results.append(r)
        return r, store, kill_node_id

    # ── TEST 4: Correctness after rejoin ──────────────────────────────────────

    def test_rejoin_correctness(self, store_before: dict, store_during: dict,
                                killed_node_id: int, wait_s: float = 35.0) -> TestResult:
        header(f"TEST 4: Data correctness after node {killed_node_id} rejoins")
        r = TestResult("rejoin_correctness")

        self.cluster.resume_node(killed_node_id)

        alive = self.cluster.alive_count()
        info(f"Waiting up to {wait_s}s for cluster to stabilise at {alive} members...")
        stabilised = self.cluster.wait_for_cluster(alive, timeout=wait_s)
        self._assert(r, stabilised,
                     f"Cluster stabilised at {alive} members",
                     f"Cluster did not stabilise in {wait_s}s")

        # Extra buffer for migration to complete
        time.sleep(5)

        c = self.cluster.client(killed_node_id, timeout=5.0)

        info(f"Checking {len(store_before)} pre-failure keys via rejoined node...")
        miss_before = wrong_before = 0
        for key, expected in store_before.items():
            resp = c.get(key)
            if resp is None or resp.errCode != ERR_OK:
                miss_before += 1
            elif resp.value != expected:
                wrong_before += 1

        self._assert(r, miss_before == 0,
                     f"All {len(store_before)} pre-failure keys present",
                     f"{miss_before} pre-failure keys missing after rejoin")
        self._assert(r, wrong_before == 0,
                     "All pre-failure values correct",
                     f"{wrong_before} pre-failure values wrong after rejoin")

        info(f"Checking {len(store_during)} during-failure keys via rejoined node...")
        miss_during = wrong_during = 0
        for key, expected in store_during.items():
            resp = c.get(key)
            if resp is None or resp.errCode != ERR_OK:
                miss_during += 1
            elif resp.value != expected:
                wrong_during += 1

        self._assert(r, miss_during == 0,
                     f"All {len(store_during)} during-failure keys present",
                     f"{miss_during} during-failure keys missing after rejoin")
        self._assert(r, wrong_during == 0,
                     "All during-failure values correct",
                     f"{wrong_during} during-failure values wrong after rejoin")

        c.close()
        self.results.append(r)
        return r

    # ── TEST 5: No stale reads after rejoin ───────────────────────────────────

    def test_no_stale_reads(self, node_id: int = 2, wait_s: float = 60.0) -> TestResult:
        header(f"TEST 5: No stale reads from node {node_id} after rejoin")
        r = TestResult("no_stale_reads")

        entry = 0 if node_id != 0 else 1
        c_entry    = self.cluster.client(entry)
        c_rejoined = self.cluster.client(node_id)

        # Write initial values
        initial = {}
        info("Writing 50 keys (node is alive)...")
        for i in range(50):
            key = f"stale_{i:04d}".encode()
            val = f"v1_{i:04d}".encode()
            resp = c_entry.put(key, val)
            if resp and resp.errCode == ERR_OK:
                initial[key] = val

        # Suspend so it misses overwrites
        self.cluster.suspend_node(node_id)
        time.sleep(3)

        # Overwrite all keys while node is down
        updated = {}
        info("Overwriting all keys while node is suspended...")
        for key in initial:
            new_val = b"v2_UPDATED_" + initial[key]
            resp = c_entry.put(key, new_val)
            if resp and resp.errCode == ERR_OK:
                updated[key] = new_val

        # Resume and wait for sync
        self.cluster.resume_node(node_id)
        info(f"Waiting {wait_s}s for node to sync...")
        alive = self.cluster.alive_count()
        self.cluster.wait_for_cluster(alive, timeout=wait_s)
        time.sleep(5)

        # Check no stale reads
        stale = 0
        info(f"Reading {len(updated)} keys directly from rejoined node...")
        for key, new_val in updated.items():
            resp = c_rejoined.get(key)
            if resp and resp.errCode == ERR_OK:
                if resp.value == initial[key]:
                    stale += 1
                    warn(f"STALE: {key!r} → got {resp.value!r}, expected {new_val!r}")

        self._assert(r, stale == 0,
                     f"No stale reads ({len(updated)} keys verified)",
                     f"{stale} stale reads from rejoined node")

        c_entry.close()
        c_rejoined.close()
        self.results.append(r)
        return r

    # ── TEST 6: Multiple simultaneous failures ────────────────────────────────

    def test_multiple_failures(self, num_keys: int = 100) -> TestResult:
        header("TEST 6: Multiple simultaneous node failures")
        r = TestResult("multiple_failures")

        if self.cluster.num_nodes < 5:
            warn("Skipping: need >= 5 nodes")
            r.add_pass()
            self.results.append(r)
            return r

        kill_count = max(1, self.cluster.num_nodes // 5)
        kill_ids   = random.sample(range(1, self.cluster.num_nodes), kill_count)
        c = self.cluster.client(0)

        store = {}
        info(f"Writing {num_keys} keys before failures...")
        for i in range(num_keys):
            key  = f"multi_{i:04d}".encode()
            val  = f"mval_{i:04d}".encode()
            resp = c.put(key, val)
            if resp and resp.errCode == ERR_OK:
                store[key] = val

        info(f"Suspending {kill_count} nodes: {kill_ids}...")
        for nid in kill_ids:
            self.cluster.suspend_node(nid)
        time.sleep(5)

        missing = sum(1 for key, val in store.items()
                      if (resp := c.get(key)) is None
                      or resp.errCode != ERR_OK
                      or resp.value != val)
        self._assert(r, missing == 0,
                     f"All keys readable with {kill_count} nodes down",
                     f"{missing} keys unreadable with {kill_count} nodes down")

        info(f"Resuming nodes {kill_ids}...")
        for nid in kill_ids:
            self.cluster.resume_node(nid)

        alive = self.cluster.alive_count()
        stabilised = self.cluster.wait_for_cluster(alive, timeout=60)
        self._assert(r, stabilised,
                     "Cluster stabilised after multi-node recovery",
                     "Cluster did not stabilise after multi-node recovery")

        c.close()
        self.results.append(r)
        return r

    # ── TEST 7: Membership count ──────────────────────────────────────────────

    def test_membership_count(self) -> TestResult:
        header("TEST 7: Membership count accuracy")
        r = TestResult("membership_count")

        expected = self.cluster.alive_count()
        counts = []
        for n in self.cluster.nodes:
            if n.suspended or not n.process:
                continue
            c = KVClient(n.host, n.port, timeout=2.0, retries=2)
            cnt = c.membership_count()
            c.close()
            if cnt > 0:
                counts.append(cnt)

        if not counts:
            r.add_fail("Could not get membership count from any node")
            fail("No membership counts received")
        else:
            consistent = len(set(counts)) == 1
            self._assert(r, consistent,
                         f"All nodes agree on membership ({counts[0]})",
                         f"Inconsistent counts: {set(counts)}")
            if consistent:
                self._assert(r, counts[0] == expected,
                             f"Count correct ({counts[0]} == {expected})",
                             f"Wrong count: {counts[0]} != {expected}")

        self.results.append(r)
        return r

    # ── TEST 8: Routing after rejoin ──────────────────────────────────────────

    def test_routing_after_rejoin(self, kill_node_id: int = 3) -> TestResult:
        header(f"TEST 8: Routing correctness after node {kill_node_id} rejoin")
        r = TestResult("routing_after_rejoin")

        entry = 0 if kill_node_id != 0 else 1
        c = self.cluster.client(entry)

        store1 = {}
        info("Writing 100 keys (all nodes up)...")
        for i in range(100):
            key  = f"route_{i:04d}".encode()
            val  = f"rval_{i:04d}".encode()
            resp = c.put(key, val)
            if resp and resp.errCode == ERR_OK:
                store1[key] = val

        self.cluster.suspend_node(kill_node_id)
        time.sleep(5)

        store2 = {}
        info("Writing 100 more keys (node down)...")
        for i in range(100, 200):
            key  = f"route_{i:04d}".encode()
            val  = f"rval_{i:04d}".encode()
            resp = c.put(key, val)
            if resp and resp.errCode == ERR_OK:
                store2[key] = val

        self.cluster.resume_node(kill_node_id)
        alive = self.cluster.alive_count()
        info(f"Waiting for cluster to stabilise at {alive} nodes...")
        self.cluster.wait_for_cluster(alive, timeout=45)
        time.sleep(5)

        all_store = {**store1, **store2}
        missing = wrong = 0
        info(f"Verifying all {len(all_store)} keys...")
        for key, expected in all_store.items():
            resp = c.get(key)
            if resp is None or resp.errCode != ERR_OK:
                missing += 1
            elif resp.value != expected:
                wrong += 1

        self._assert(r, missing == 0,
                     f"All {len(all_store)} keys accessible after rejoin",
                     f"{missing} keys missing after rejoin")
        self._assert(r, wrong == 0,
                     "All values correct after rejoin",
                     f"{wrong} values wrong after rejoin")

        c.close()
        self.results.append(r)
        return r

    # ── Summary ───────────────────────────────────────────────────────────────

    def print_summary(self) -> bool:
        print(f"\n{BOLD}{'═'*60}{RESET}")
        print(f"{BOLD}  TEST SUMMARY{RESET}")
        print(f"{BOLD}{'═'*60}{RESET}")
        total_pass = total_fail = 0
        for r in self.results:
            status = f"{GREEN}PASS{RESET}" if r.ok else f"{RED}FAIL{RESET}"
            print(f"  [{status}] {r.name:35s}  {r.passed}✓  {r.failed}✗")
            for e in r.errors:
                print(f"           {RED}→ {e}{RESET}")
            total_pass += r.passed
            total_fail += r.failed
        print(f"{BOLD}{'─'*60}{RESET}")
        print(f"  Total: {GREEN}{total_pass} passed{RESET}, {RED}{total_fail} failed{RESET}")
        print(f"{BOLD}{'═'*60}{RESET}\n")
        return total_fail == 0


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Distributed KV Store Test Suite")
    parser.add_argument("--jar",        required=True, help="Path to server jar (e.g. target/A11-1.0-SNAPSHOT-jar-with-dependencies.jar)")
    parser.add_argument("--nodes",      type=int, default=10, help="Number of nodes to start (default 10)")
    parser.add_argument("--host",       default="127.0.0.1")
    parser.add_argument("--skip-start", action="store_true", help="Assume nodes already running")
    parser.add_argument("--test",       default="all",
                        help="Test to run: all | basic | bulk | failure | rejoin | stale | multi | membership | routing")
    args = parser.parse_args()

    cluster = Cluster(args.jar, args.nodes, args.host)
    suite   = TestSuite(cluster)

    try:
        if not args.skip_start:
            cluster.start_all()
            info(f"Waiting for {args.nodes} nodes to start (grace period ~20s)...")
            up = cluster.wait_for_nodes_up(timeout=50)
            if not up:
                fail("Not all nodes came up. Check /tmp/node_1200*.log")
                sys.exit(1)
            ok(f"All {args.nodes} nodes are responding")

            info("Waiting for membership to stabilise...")
            stable = cluster.wait_for_cluster(args.nodes, timeout=70)
            if not stable:
                warn("Membership did not fully stabilise, proceeding anyway")
            else:
                ok(f"Cluster stable at {args.nodes} members")

        t = args.test

        if t in ("all", "basic"):
            suite.test_basic_ops()

        bulk_store = {}
        if t in ("all", "bulk"):
            _, bulk_store = suite.test_bulk_put_get(num_keys=200)

        during_store = {}
        killed_id = 1
        if t in ("all", "failure"):
            _, during_store, killed_id = suite.test_write_during_failure(
                kill_node_id=1, num_keys=100)

        if t in ("all", "rejoin"):
            suite.test_rejoin_correctness(
                store_before=bulk_store,
                store_during=during_store,
                killed_node_id=killed_id,
                wait_s=60.0,
            )

        if t in ("all", "stale"):
            stale_node = 2 if killed_id != 2 else 3
            suite.test_no_stale_reads(node_id=stale_node, wait_s=60.0)

        if t in ("all", "multi"):
            suite.test_multiple_failures(num_keys=100)

        if t in ("all", "membership"):
            suite.test_membership_count()

        if t in ("all", "routing"):
            routing_node = 3 if killed_id != 3 else 4
            suite.test_routing_after_rejoin(kill_node_id=routing_node)

        success = suite.print_summary()
        sys.exit(0 if success else 1)

    finally:
        if not args.skip_start:
            info("Shutting down all nodes...")
            cluster.stop_all()


if __name__ == "__main__":
    main()
