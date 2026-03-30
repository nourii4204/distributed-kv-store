#!/usr/bin/env python3
"""
Targeted rejoin debug test.
Suspends 3 nodes, writes keys, resumes them, waits, then checks
every node for each violated key to understand the failure pattern.

Usage:
    python3 debug_rejoin.py --nodes 172.31.12.119:12000,...  (comma separated)
    python3 debug_rejoin.py --local --n 40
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
from concurrent.futures import ThreadPoolExecutor, as_completed

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import kv_request_pb2
import kv_response_pb2
import msg_pb2

CMD_PUT        = 0x01
CMD_GET        = 0x02
CMD_IS_ALIVE   = 0x05

ERR_OK     = 0x00
ERR_NO_KEY = 0x01

GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
BLUE   = "\033[94m"
RESET  = "\033[0m"
BOLD   = "\033[1m"

def log(msg):  print(f"[{time.strftime('%H:%M:%S')}] {msg}")
def ok(msg):   print(f"  {GREEN}✓{RESET} {msg}")
def fail(msg): print(f"  {RED}✗{RESET} {msg}")
def info(msg): print(f"  {BLUE}→{RESET} {msg}")
def warn(msg): print(f"  {YELLOW}!{RESET} {msg}")


class KVClient:
    def __init__(self, host, port, timeout=2.0, retries=3):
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
        return (ip + struct.pack('>H', random.randint(0, 0xFFFF))
                   + struct.pack('>H', random.randint(0, 0xFFFF))
                   + struct.pack('>Q', int(time.time() * 1000)))

    def _send(self, req):
        payload  = req.SerializeToString()
        msg_id   = self._msg_id()
        checksum = zlib.crc32(msg_id + payload) & 0xFFFFFFFFFFFFFFFF
        m = msg_pb2.Msg()
        m.messageID = msg_id
        m.payload   = payload
        m.checkSum  = checksum
        packet = m.SerializeToString()

        wait = 0.05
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
                wait = min(wait * 2, 1.0)
                time.sleep(wait)
            except:
                wait = min(wait * 2, 1.0)
                time.sleep(wait)
        return None

    def put(self, key, value):
        return self._send(kv_request_pb2.KVRequest(
            command=CMD_PUT, key=key, value=value, version=1))

    def get(self, key):
        return self._send(kv_request_pb2.KVRequest(command=CMD_GET, key=key))

    def is_alive(self):
        r = self._send(kv_request_pb2.KVRequest(command=CMD_IS_ALIVE))
        return r is not None and r.errCode == ERR_OK

    def close(self):
        self.sock.close()


def put_keys(nodes, kvs, workers=64):
    results = {}
    alive = [n for n in nodes if not n.get('susp')]

    def do_put(item):
        key, val = item
        n = random.choice(alive)
        c = KVClient(n['host'], n['port'], timeout=5.0, retries=5)
        r = c.put(key, val)
        c.close()
        return key, (r is not None and r.errCode == ERR_OK)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(do_put, item): item for item in kvs.items()}
        for f in as_completed(futs):
            k, s = f.result()
            results[k] = s
    return results


def get_keys(nodes, keys, workers=64):
    results = {}
    alive = [n for n in nodes if not n.get('susp')]

    def do_get(key):
        n = random.choice(alive)
        c = KVClient(n['host'], n['port'], timeout=5.0, retries=5)
        r = c.get(key)
        c.close()
        return key, (r.value if r and r.errCode == ERR_OK else None)

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(do_get, k): k for k in keys}
        for f in as_completed(futs):
            k, v = f.result()
            results[k] = v
    return results


def check_key_on_all_nodes(nodes, key, expected):
    """Check what value every node has for this key."""
    results = []
    for n in nodes:
        if n.get('susp'):
            results.append((n['addr'], 'SUSPENDED', None))
            continue
        c = KVClient(n['host'], n['port'], timeout=1.5, retries=1)
        r = c.get(key)
        c.close()
        if r is None:
            results.append((n['addr'], 'TIMEOUT', None))
        elif r.errCode == ERR_NO_KEY:
            results.append((n['addr'], 'NOT_FOUND', None))
        elif r.errCode == ERR_OK:
            if r.value == expected:
                results.append((n['addr'], 'CORRECT', r.value))
            else:
                results.append((n['addr'], 'STALE', r.value))
        else:
            results.append((n['addr'], f'ERR_{r.errCode}', None))
    return results


def run_test(nodes, K=200, twait=30, suspend_ids=None):
    """
    Mirrors grader Stage 3e:
    1. Write K keys
    2. Update K/2 keys
    3. Suspend 3 nodes
    4. Wait twait
    5. Resume 3 nodes
    6. Wait twait
    7. Check all keys — diagnose failures per-node
    """
    log(f"Starting debug test: K={K}, twait={twait}s, nodes={len(nodes)}")

    # Step 1: Write K keys
    kvs = {}
    for i in range(K):
        kvs[f"dbg_{i:05d}".encode()] = f"v1_{i:05d}".encode()

    info(f"Writing {K} initial keys...")
    res = put_keys(nodes, kvs)
    ok_count = sum(1 for v in res.values() if v)
    info(f"  {ok_count}/{K} succeeded")

    # Step 2: Update K/2 keys
    to_update = random.sample(list(kvs.keys()), K // 2)
    new_vals = {k: f"v2_{k.decode()}".encode() for k in to_update}
    info(f"Updating {len(to_update)} keys...")
    res2 = put_keys(nodes, new_vals)
    stored = {k for k, s in res2.items() if s}
    expected = dict(kvs)
    for k in stored:
        expected[k] = new_vals[k]
    info(f"  {len(stored)}/{len(to_update)} updates succeeded")

    # Step 3: Suspend nodes
    if suspend_ids is None:
        candidates = list(range(1, len(nodes)))
        suspend_ids = random.sample(candidates, min(3, len(candidates)))

    log(f"Suspending nodes {suspend_ids}...")
    for idx in suspend_ids:
        n = nodes[idx]
        if n.get('pid'):
            os.kill(n['pid'], signal.SIGSTOP)
            n['susp'] = True
            info(f"  Suspended {n['addr']} (pid {n['pid']})")

    # Step 4: Wait for detection
    info(f"Waiting {twait}s for failure detection...")
    time.sleep(twait)

    # Step 5: Resume nodes
    log(f"Resuming nodes {suspend_ids}...")
    for idx in suspend_ids:
        n = nodes[idx]
        if n.get('pid'):
            os.kill(n['pid'], signal.SIGCONT)
            n['susp'] = False
            info(f"  Resumed {n['addr']} (pid {n['pid']})")

    # Step 6: Wait for migration
    info(f"Waiting {twait}s for migration to complete...")
    time.sleep(twait)

    # Step 7: Check all keys
    log("Checking all keys...")
    get_res = get_keys(nodes, list(expected.keys()))

    violations = []
    missing    = []
    for key, exp in expected.items():
        got = get_res.get(key)
        if got is None:
            missing.append(key)
        elif got != exp:
            violations.append((key, got, exp))

    info(f"Results: {K - len(violations) - len(missing)}/{K} correct, "
         f"{len(violations)} stale, {len(missing)} missing")

    if not violations and not missing:
        ok("ALL KEYS CORRECT")
        return

    # Diagnose failures
    print(f"\n{BOLD}{'─'*60}{RESET}")
    print(f"{BOLD}DIAGNOSING {min(5, len(violations))} STALE KEYS{RESET}")
    print(f"{BOLD}{'─'*60}{RESET}")

    for key, got, exp in violations[:5]:
        warn(f"Key {key!r}: got={got!r} expected={exp!r}")
        node_results = check_key_on_all_nodes(nodes, key, exp)

        correct_nodes = [addr for addr, status, _ in node_results if status == 'CORRECT']
        stale_nodes   = [addr for addr, status, _ in node_results if status == 'STALE']
        missing_nodes = [addr for addr, status, _ in node_results if status == 'NOT_FOUND']
        timeout_nodes = [addr for addr, status, _ in node_results if status == 'TIMEOUT']

        print(f"    CORRECT on:  {correct_nodes}")
        print(f"    STALE on:    {stale_nodes}")
        print(f"    MISSING on:  {missing_nodes}")
        print(f"    TIMEOUT on:  {timeout_nodes}")
        print(f"    SUSPENDED:   {[n['addr'] for n in nodes if n.get('susp')]}")

        # Key insight: are stale nodes the ones that were suspended?
        suspended_addrs = {nodes[i]['addr'] for i in suspend_ids}
        stale_were_suspended   = [a for a in stale_nodes if a in suspended_addrs]
        stale_never_suspended  = [a for a in stale_nodes if a not in suspended_addrs]

        if stale_were_suspended:
            fail(f"    → Stale on PREVIOUSLY SUSPENDED nodes: {stale_were_suspended}")
            fail(f"      Migration to rejoined node is not working / being overwritten")
        if stale_never_suspended:
            fail(f"    → Stale on NEVER-SUSPENDED nodes: {stale_never_suspended}")
            fail(f"      reReplicateAfterDeath sent wrong value to these nodes")
        print()

    if missing:
        print(f"\n{BOLD}DIAGNOSING {min(3, len(missing))} MISSING KEYS{RESET}")
        for key in missing[:3]:
            warn(f"Key {key!r} missing from random GET")
            node_results = check_key_on_all_nodes(nodes, key, expected[key])
            for addr, status, val in node_results:
                print(f"    {addr}: {status}" + (f" ({val!r})" if val else ""))


def parse_nodes_remote(nodes_str):
    """Parse comma-separated host:port list."""
    nodes = []
    for addr in nodes_str.split(','):
        addr = addr.strip()
        host, port = addr.rsplit(':', 1)
        nodes.append({'addr': addr, 'host': host, 'port': int(port), 'pid': None, 'susp': False})
    return nodes


def start_local_nodes(jar, n, base_port=12000):
    """Start n local nodes for testing."""
    nodes_file = "/tmp/debug_nodes.txt"
    nodes = []
    for i in range(n):
        port = base_port + i
        nodes.append({
            'addr': f"127.0.0.1:{port}",
            'host': "127.0.0.1",
            'port': port,
            'pid':  None,
            'susp': False
        })

    with open(nodes_file, "w") as f:
        for nd in nodes:
            f.write(f"{nd['host']}:{nd['port']}\n")

    info(f"Starting {n} local nodes...")
    for nd in nodes:
        log_f = open(f"/tmp/debug_node_{nd['port']}.log", "w")
        p = subprocess.Popen(
            ["java", "-Xmx64m", "-jar", jar,
             str(nd['port']), nd['addr'], nodes_file],
            stdout=log_f, stderr=log_f
        )
        nd['pid'] = p.pid
        nd['proc'] = p
        time.sleep(0.05)

    info("Waiting for nodes to start...")
    deadline = time.time() + 50
    while time.time() < deadline:
        all_up = True
        for nd in nodes:
            c = KVClient(nd['host'], nd['port'], timeout=1.0, retries=1)
            if not c.is_alive():
                all_up = False
                c.close()
                break
            c.close()
        if all_up:
            ok("All nodes up")
            break
        time.sleep(1)

    info("Waiting 25s for membership to stabilise...")
    time.sleep(25)
    return nodes


def stop_local_nodes(nodes):
    for nd in nodes:
        if nd.get('susp') and nd.get('pid'):
            try: os.kill(nd['pid'], signal.SIGCONT)
            except: pass
        if nd.get('proc'):
            try:
                nd['proc'].terminate()
                nd['proc'].wait(timeout=3)
            except:
                try: nd['proc'].kill()
                except: pass


def main():
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--nodes', help='Comma-separated host:port list (remote)')
    group.add_argument('--local', action='store_true', help='Start local nodes')

    parser.add_argument('--jar',    help='Jar path (required for --local)')
    parser.add_argument('--n',      type=int, default=40, help='Node count for --local')
    parser.add_argument('--K',      type=int, default=200, help='Number of keys')
    parser.add_argument('--twait',  type=int, default=30,  help='Wait time seconds')
    parser.add_argument('--suspend', help='Comma-separated node indices to suspend (e.g. 1,2,3)')
    args = parser.parse_args()

    suspend_ids = None
    if args.suspend:
        suspend_ids = [int(x) for x in args.suspend.split(',')]

    nodes = None
    try:
        if args.local:
            if not args.jar:
                print("--jar required with --local")
                sys.exit(1)
            nodes = start_local_nodes(args.jar, args.n)
            run_test(nodes, K=args.K, twait=args.twait, suspend_ids=suspend_ids)
        else:
            nodes = parse_nodes_remote(args.nodes)
            info(f"Using {len(nodes)} remote nodes (no suspend/resume control)")
            info("Run manually: suspend nodes, then run with --skip-suspend")
            run_test(nodes, K=args.K, twait=args.twait, suspend_ids=suspend_ids)
    finally:
        if args.local and nodes:
            info("Stopping local nodes...")
            stop_local_nodes(nodes)


if __name__ == '__main__':
    main()
