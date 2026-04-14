#!/usr/bin/env python3
"""
Consistency test mirroring the grader's Stage 3.

Usage:
    python3 test_consistency.py --jar target/A11-1.0-SNAPSHOT-jar-with-dependencies.jar --nodes 40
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
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kv_request_pb2
import kv_response_pb2
import msg_pb2

CMD_PUT        = 0x01
CMD_GET        = 0x02
CMD_WIPEOUT    = 0x04
CMD_IS_ALIVE   = 0x05
CMD_MEMBERSHIP = 0x06

ERR_OK     = 0x00
ERR_NO_KEY = 0x01

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
RESET  = "\033[0m"
BOLD   = "\033[1m"

def ok(msg):   print(f"  {GREEN}✓{RESET} {msg}")
def fail(msg): print(f"  {RED}✗{RESET} {msg}")
def info(msg): print(f"  {BLUE}→{RESET} {msg}")
def warn(msg): print(f"  {YELLOW}!{RESET} {msg}")


# ── Client ────────────────────────────────────────────────────────────────────

class KVClient:
    def __init__(self, host, port, timeout=3.0, retries=5):
        self.host    = host
        self.port    = port
        self.timeout = timeout
        self.retries = retries
        self.sock    = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.settimeout(timeout)

    def _msg_id(self):
        try:
            ip = socket.inet_aton(socket.gethostbyname(socket.gethostname()))
        except:
            ip = b'\x7f\x00\x00\x01'
        return ip + struct.pack('>H', random.randint(1024,65535)) \
                   + struct.pack('>H', random.randint(0,65535)) \
                   + struct.pack('>Q', int(time.time()*1000))

    def _send(self, req):
        payload  = req.SerializeToString()
        msg_id   = self._msg_id()
        checksum = zlib.crc32(msg_id + payload) & 0xFFFFFFFFFFFFFFFF
        m = msg_pb2.Msg()
        m.messageID = msg_id
        m.payload   = payload
        m.checkSum  = checksum
        packet = m.SerializeToString()

        wait = 0.1
        for _ in range(self.retries):
            try:
                self.sock.sendto(packet, (self.host, self.port))
                data, _ = self.sock.recvfrom(65536)
                rm = msg_pb2.Msg()
                rm.ParseFromString(data)
                resp = kv_response_pb2.KVResponse()
                resp.ParseFromString(rm.payload)
                return resp
            except socket.timeout:
                wait = min(wait*2, 2.0)
                time.sleep(wait)
            except:
                wait = min(wait*2, 2.0)
                time.sleep(wait)
        return None

    def put(self, key, value):
        return self._send(kv_request_pb2.KVRequest(command=CMD_PUT, key=key, value=value, version=1))

    def get(self, key):
        return self._send(kv_request_pb2.KVRequest(command=CMD_GET, key=key))

    def wipeout(self):
        return self._send(kv_request_pb2.KVRequest(command=CMD_WIPEOUT))

    def is_alive(self):
        r = self._send(kv_request_pb2.KVRequest(command=CMD_IS_ALIVE))
        return r is not None and r.errCode == ERR_OK

    def membership(self):
        r = self._send(kv_request_pb2.KVRequest(command=CMD_MEMBERSHIP))
        return r.membershipCount if r and r.HasField('membershipCount') else -1

    def close(self):
        self.sock.close()


# ── Cluster ───────────────────────────────────────────────────────────────────

@dataclass
class Node:
    idx:  int
    host: str
    port: int
    proc: object = None
    pid:  int    = None
    susp: bool   = False

class Cluster:
    BASE = 12000
    def __init__(self, jar, n, host="127.0.0.1"):
        self.jar   = jar
        self.n     = n
        self.host  = host
        self.nodes = [Node(i, host, self.BASE+i) for i in range(n)]
        self.nodes_file = None

    def start_all(self):
        self.nodes_file = "/tmp/kvnodes.txt"
        with open(self.nodes_file, "w") as f:
            for nd in self.nodes:
                f.write(f"{nd.host}:{nd.port}\n")
        info(f"Starting {self.n} nodes...")
        for nd in self.nodes:
            log = open(f"/tmp/node_{nd.port}.log", "w")
            cmd = ["java", "-Xmx64m", "-jar", self.jar,
                   str(nd.port), f"{nd.host}:{nd.port}", self.nodes_file]
            nd.proc = subprocess.Popen(cmd, stdout=log, stderr=log)
            nd.pid  = nd.proc.pid
            time.sleep(0.05)

    def stop_all(self):
        for nd in self.nodes:
            if nd.susp and nd.pid:
                try: os.kill(nd.pid, signal.SIGCONT)
                except: pass
            if nd.proc:
                try:
                    nd.proc.terminate()
                    nd.proc.wait(timeout=3)
                except:
                    try: nd.proc.kill()
                    except: pass

    def suspend(self, idx):
        nd = self.nodes[idx]
        if nd.pid and not nd.susp:
            os.kill(nd.pid, signal.SIGSTOP)
            nd.susp = True

    def resume(self, idx):
        nd = self.nodes[idx]
        if nd.pid and nd.susp:
            os.kill(nd.pid, signal.SIGCONT)
            nd.susp = False

    def client(self, idx=0, timeout=3.0):
        nd = self.nodes[idx]
        return KVClient(nd.host, nd.port, timeout=timeout)

    def alive_client(self, timeout=3.0):
        for nd in self.nodes:
            if not nd.susp and nd.proc:
                return KVClient(nd.host, nd.port, timeout=timeout)
        raise RuntimeError("no alive nodes")

    def alive_count(self):
        return sum(1 for nd in self.nodes if not nd.susp and nd.proc)

    def wait_up(self, timeout=50):
        deadline = time.time() + timeout
        while time.time() < deadline:
            all_up = True
            for nd in self.nodes:
                if nd.susp or not nd.proc: continue
                c = KVClient(nd.host, nd.port, timeout=1.0, retries=1)
                if not c.is_alive():
                    all_up = False
                    c.close()
                    break
                c.close()
            if all_up: return True
            time.sleep(1)
        return False

    def wait_membership(self, expected, timeout=70):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                c = self.alive_client()
                cnt = c.membership()
                c.close()
                if cnt == expected: return True
            except: pass
            time.sleep(2)
        return False

    def wipeout_all(self):
        for nd in self.nodes:
            if nd.susp or not nd.proc: continue
            c = KVClient(nd.host, nd.port, timeout=2.0, retries=2)
            c.wipeout()
            c.close()


# ── Concurrent PUT/GET helpers ────────────────────────────────────────────────

def concurrent_put(cluster, kvs, workers=32):
    """PUT all key/value pairs. Returns dict of key -> True/False success."""
    nodes = [nd for nd in cluster.nodes if not nd.susp and nd.proc]
    results = {}

    def do_put(item):
        key, val = item
        nd = random.choice(nodes)
        c  = KVClient(nd.host, nd.port, timeout=5.0, retries=5)
        r  = c.put(key, val)
        c.close()
        return key, (r is not None and r.errCode == ERR_OK)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(do_put, item): item for item in kvs.items()}
        for f in as_completed(futs):
            key, success = f.result()
            results[key] = success
    return results

def concurrent_get(cluster, keys, workers=32):
    """GET all keys. Returns dict of key -> value bytes or None."""
    nodes = [nd for nd in cluster.nodes if not nd.susp and nd.proc]
    results = {}

    def do_get(key):
        nd = random.choice(nodes)
        c  = KVClient(nd.host, nd.port, timeout=5.0, retries=5)
        r  = c.get(key)
        c.close()
        if r and r.errCode == ERR_OK:
            return key, r.value
        return key, None

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(do_get, k): k for k in keys}
        for f in as_completed(futs):
            key, val = f.result()
            results[key] = val
    return results


# ── Main test ─────────────────────────────────────────────────────────────────

def run_consistency_test(cluster, K=500, ITER=4, TWAIT=30, RF=4, workers=32):
    """
    Mirrors the grader's Stage 3 with print statements to diagnose failures.
    Uses small K by default for local debugging — set K=40000 for full grader test.
    """
    print(f"\n{BOLD}{'═'*60}{RESET}")
    print(f"{BOLD}  CONSISTENCY TEST  K={K} ITER={ITER} Twait={TWAIT}s RF={RF}{RESET}")
    print(f"{BOLD}{'═'*60}{RESET}\n")

    # ── Step 1: Clean state ───────────────────────────────────────────────────
    info("Step 1: Wipeout all nodes...")
    cluster.wipeout_all()
    time.sleep(2)

    info("Waiting for membership to stabilise...")
    stable = cluster.wait_membership(cluster.n, timeout=70)
    if not stable:
        warn(f"Membership did not reach {cluster.n} — proceeding anyway")
    else:
        ok(f"Cluster stable at {cluster.n} members")

    # ── Step 2: PUT K keys and verify immediately ─────────────────────────────
    info(f"\nStep 2: PUT {K} keys and verify immediately...")
    kvs = {}
    for i in range(K):
        key = f"key_{i:06d}".encode()
        val = f"val_v0_{i:06d}".encode()
        kvs[key] = val

    put_results = concurrent_put(cluster, kvs, workers=workers)
    put_ok  = sum(1 for v in put_results.values() if v)
    put_fail = K - put_ok
    info(f"PUT results: {put_ok}/{K} succeeded, {put_fail} failed")
    if put_ok < K * 0.99:
        fail(f"ABORT: only {put_ok}/{K} PUTs succeeded in initial write")
        return False

    # Verify immediately
    info("Verifying all keys immediately after PUT...")
    get_results = concurrent_get(cluster, kvs.keys(), workers=workers)
    wrong = 0
    for key, expected in kvs.items():
        got = get_results.get(key)
        if got != expected:
            wrong += 1
            if wrong <= 5:
                warn(f"  Immediate verify fail: {key!r} expected={expected!r} got={got!r}")
    if wrong > 0:
        fail(f"ABORT: {wrong} keys wrong on immediate verify — major correctness issue")
        return False
    ok(f"All {K} keys verified immediately after PUT")

    # current expected values
    expected_vals = dict(kvs)
    # track which nodes are suspended
    suspended = set()

    total_violations = 0
    total_checked    = 0

    # ── Step 3: ITER rounds ───────────────────────────────────────────────────
    for iteration in range(ITER):
        print(f"\n{BOLD}── ITERATION {iteration+1}/{ITER} ──────────────────────────────{RESET}")

        # 3.1: PUT new values for K/2 random keys
        keys_to_update = random.sample(list(kvs.keys()), K // 2)
        new_vals = {}
        for key in keys_to_update:
            new_vals[key] = f"val_v{iteration+1}_{key.decode()}".encode()

        info(f"3.1: Updating {len(keys_to_update)} keys...")
        update_results = concurrent_put(cluster, new_vals, workers=workers)
        stored   = {k for k, ok_ in update_results.items() if ok_}
        not_stored = {k for k, ok_ in update_results.items() if not ok_}

        # Update expected only for successfully stored keys
        for key in stored:
            expected_vals[key] = new_vals[key]

        put_success_pct = len(stored) / len(keys_to_update) * 100
        info(f"    {len(stored)}/{len(keys_to_update)} PUTs succeeded ({put_success_pct:.1f}%)")
        if len(not_stored) > 0:
            warn(f"    {len(not_stored)} PUTs failed (marked NOT_STORED)")
        if put_success_pct < 90:
            fail(f"ABORT: PUT success {put_success_pct:.1f}% < 90%")
            return False

        # 3.2: Suspend or resume R-1 nodes at random
        candidates = list(range(1, cluster.n))  # never touch node 0 (entry point)
        toggle_count = RF - 1  # = 3

        info(f"3.2: Toggling {toggle_count} nodes...")
        toggled = random.sample(candidates, toggle_count)
        for nid in toggled:
            if nid in suspended:
                cluster.resume(nid)
                suspended.discard(nid)
                info(f"    Resumed  node {nid} (port {cluster.BASE+nid})")
            else:
                cluster.suspend(nid)
                suspended.add(nid)
                info(f"    Suspended node {nid} (port {cluster.BASE+nid})")

        info(f"    Currently suspended: {sorted(suspended)}")

        # 3.3: Wait Twait
        info(f"3.3: Waiting {TWAIT}s for membership + replica repair...")
        time.sleep(TWAIT)

        # 3.4: Verify all K keys
        info(f"3.4: Verifying all {K} keys...")
        get_results = concurrent_get(cluster, kvs.keys(), workers=workers)

        violations  = 0
        missing     = 0
        stale       = 0
        wrong_other = 0

        stale_examples  = []
        missing_examples = []

        for key in kvs.keys():
            got      = get_results.get(key)
            expected = expected_vals[key]

            if got is None:
                missing += 1
                violations += 1
                if len(missing_examples) < 3:
                    missing_examples.append(key)
            elif got != expected:
                # Was it a stale read (got an older version)?
                orig = kvs[key]
                if got == orig or got.startswith(b"val_v"):
                    stale += 1
                else:
                    wrong_other += 1
                violations += 1
                if len(stale_examples) < 3:
                    stale_examples.append((key, got, expected))

        total_violations += violations
        total_checked    += K

        # ── Detailed diagnosis ────────────────────────────────────────────────
        if violations > 0:
            fail(f"VIOLATIONS: {violations}/{K} keys wrong "
                 f"(missing={missing}, stale={stale}, other={wrong_other})")

            if missing_examples:
                warn("  Sample missing keys:")
                for key in missing_examples:
                    warn(f"    {key!r} — expected {expected_vals[key]!r}")
                    # Try reading directly from each node to find where it is
                    _debug_key_location(cluster, key, expected_vals[key])

            if stale_examples:
                warn("  Sample stale reads:")
                for key, got, exp in stale_examples:
                    warn(f"    {key!r}: got={got!r} expected={exp!r}")
                    _debug_key_location(cluster, key, exp)
        else:
            ok(f"All {K} keys correct after iteration {iteration+1}")

        # 3.5: Stats
        print(f"  Stats: iter={iteration+1} violations={violations} "
              f"suspended={sorted(suspended)}")

    # ── Final summary ─────────────────────────────────────────────────────────
    print(f"\n{BOLD}{'═'*60}{RESET}")
    print(f"{BOLD}  FINAL: {total_violations} violations across "
          f"{total_checked} checks ({ITER} iterations){RESET}")
    print(f"{BOLD}{'═'*60}{RESET}\n")
    return total_violations == 0


def _debug_key_location(cluster, key, expected):
    """Check every node to find where the key lives and what value it has."""
    print(f"      [DEBUG] Locating {key!r} across all nodes:")
    found_correct  = []
    found_stale    = []
    found_missing  = []

    for nd in cluster.nodes:
        if nd.susp or not nd.proc:
            print(f"        node {nd.idx} (port {nd.port}): SUSPENDED")
            continue
        c = KVClient(nd.host, nd.port, timeout=1.5, retries=1)
        r = c.get(key)
        c.close()
        if r is None:
            print(f"        node {nd.idx} (port {nd.port}): TIMEOUT")
        elif r.errCode == ERR_NO_KEY:
            found_missing.append(nd.idx)
            print(f"        node {nd.idx} (port {nd.port}): NOT FOUND")
        elif r.errCode == ERR_OK:
            if r.value == expected:
                found_correct.append(nd.idx)
                print(f"        node {nd.idx} (port {nd.port}): CORRECT {r.value!r}")
            else:
                found_stale.append(nd.idx)
                print(f"        node {nd.idx} (port {nd.port}): STALE   {r.value!r} (want {expected!r})")
        else:
            print(f"        node {nd.idx} (port {nd.port}): ERR {r.errCode}")

    print(f"      [DEBUG] correct={found_correct} stale={found_stale} missing={found_missing}")


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--jar",     required=True)
    parser.add_argument("--nodes",   type=int, default=40)
    parser.add_argument("--K",       type=int, default=500,
                        help="Number of keys (use 40000 for grader scale)")
    parser.add_argument("--iter",    type=int, default=4)
    parser.add_argument("--twait",   type=int, default=30)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--skip-start", action="store_true")
    args = parser.parse_args()

    cluster = Cluster(args.jar, args.nodes)

    try:
        if not args.skip_start:
            cluster.start_all()
            info("Waiting for nodes to start...")
            if not cluster.wait_up(timeout=50):
                fail("Not all nodes came up")
                sys.exit(1)
            ok(f"All {args.nodes} nodes up")
            info("Waiting for membership...")
            if not cluster.wait_membership(args.nodes, timeout=70):
                warn("Membership did not stabilise, proceeding anyway")
            else:
                ok(f"Cluster stable at {args.nodes} members")

        success = run_consistency_test(
            cluster,
            K=args.K,
            ITER=args.iter,
            TWAIT=args.twait,
            RF=4,
            workers=args.workers,
        )
        sys.exit(0 if success else 1)

    finally:
        if not args.skip_start:
            info("Stopping nodes...")
            cluster.stop_all()


if __name__ == "__main__":
    main()