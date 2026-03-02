#!/usr/bin/env python3
import subprocess
import time
import sys
import statistics
import random
import os
import signal
from typing import List, Dict

# Import your actual Chord implementation
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from chord import ChordNode, hash_key
from data_structures import NodeInfo

# --- CONFIGURATION ---
PYTHON_CMD = "python3"
SCRIPT_NAME = "../main.py"
BASE_PORT = 10000
NUM_NODES = 16
ITERATIONS = 50


class LatencyBenchmark:
    def __init__(self):
        self.processes = {}  # Map port -> Popen object
        self.base_port = BASE_PORT  # <--- FIXED: Defined this
        self.bootstrap_port = BASE_PORT
        self.client_node = None

    # --- INFRASTRUCTURE MANAGEMENT ---

    def kill_specific_node(self, target_port):
        """Targeted assassination of a specific node."""
        if target_port in self.processes:
            print(f"\n☠️  SNIPER KILL on port {target_port} (Owner of target key)...")
            try:
                os.killpg(os.getpgid(self.processes[target_port].pid), signal.SIGTERM)
                del self.processes[target_port]
                # DO NOT SLEEP HERE. We want to hit the error immediately.
            except ProcessLookupError:
                print("Node was already dead.")
        else:
            print(f"Could not find node {target_port} to kill.")

    def start_node(self, port: int, bootstrap_port: int = None):
        """Start a single Chord node in a subprocess."""
        cmd = [PYTHON_CMD, SCRIPT_NAME, "--port", str(port), "--id", str(port)]
        if bootstrap_port:
            cmd.extend(["--bootstrap", f"localhost:{bootstrap_port}"])

        # CHANGE: We now print errors to the console instead of hiding them
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.DEVNULL, # Keep stdout hidden to reduce noise
            stderr=sys.stderr,         # SHOW ERRORS!
            preexec_fn=os.setsid
        )
        self.processes[port] = proc
        return proc

    def create_ring(self):
        print(f"🚀 Starting {NUM_NODES} nodes...")

        # 1. Start Bootstrap
        self.start_node(self.bootstrap_port)
        time.sleep(2)  # Give bootstrap time to init

        # 2. Start the rest
        for i in range(1, NUM_NODES):
            port = self.base_port + i
            self.start_node(port, self.bootstrap_port)
            time.sleep(0.1)  # Stagger slightly to avoid port contention

        print("⏳ Waiting 10s for ring stabilization...")
        time.sleep(10)

        # 3. Initialize the Client (In-process)
        # This client runs inside this script, talking to the subprocesses
        client_port = 20000 + random.randint(1, 5000)
        print(f"🔌 Initializing Benchmark Client on port {client_port}...")
        me = NodeInfo(random.randint(0, 65000), "localhost", client_port)
        self.client_node = ChordNode(me)
        time.sleep(1)
        self.client_node.join("localhost", self.bootstrap_port)
        time.sleep(1)

    def kill_random_node(self):
        """Simulate a node failure by killing one subprocess."""
        # Pick a node that isn't the bootstrap (to keep entry point alive)
        victim_port = self.base_port + random.randint(1, NUM_NODES - 1)

        if victim_port in self.processes:
            print(f"\n☠️  KILLING NODE on port {victim_port} to simulate failure...")
            try:
                os.killpg(os.getpgid(self.processes[victim_port].pid), signal.SIGTERM)
                del self.processes[victim_port]
                time.sleep(2)  # Allow failure detection logic to kick in
            except ProcessLookupError:
                print("Node was already dead.")
        else:
            print(f"Could not find node {victim_port} to kill.")

    def stop_all(self):
        """Cleanup all processes."""
        print("\n🧹 Cleaning up...")
        if self.client_node:
            self.client_node.leave()

        for port, proc in self.processes.items():
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except:
                pass
        print("Done.")

    # --- BENCHMARK LOGIC ---

    def run_requests(self, label, count, forced_key=None):
        print(f"\n--- Running {count} requests for [{label}] ---")
        results = []

        for i in range(count):
            # If we have a forced_key, use it. Otherwise, random.
            if forced_key:
                key = forced_key
            else:
                key = f"bench_{label}_{i}_{random.randint(1, 9999)}"

            val = "X" * 100

            try:
                stats = self.client_node.client_put_with_stats(key, val)

                # Check for failure
                if stats['status'] == 'failed':
                    sys.stdout.write("x")
                    sys.stdout.flush()
                    # If you want to record the time cost of the failure, append it here
                    # Otherwise, continue
                    continue

                results.append(stats)
                sys.stdout.write(".")
                sys.stdout.flush()
            except Exception as e:
                sys.stdout.write("E")

            # Remove the throttle for the degraded test to ensure we hit the race condition
            if label == "Healthy":
                time.sleep(0.1)

        print("\n")
        return results

    def print_report(self, name, results):
        if not results:
            print(f"No data for {name}")
            return

        print(f"\n📊 {name} LATENCY BREAKDOWN")
        print(f"{'Component':<25} | {'Median':>10} | {'P95':>10} | {'% of Total'}")
        print("-" * 65)

        # Extract
        routing = [r['routing_ms'] for r in results]
        network = [r['network_ms'] for r in results]
        storage = [r['storage_ms'] for r in results]
        total = [r['total_ms'] for r in results]

        # Stats Helper
        def get_p(data, p):
            if not data: return 0.0
            return sorted(data)[int(len(data) * (p / 100))]

        # Calculate
        m_route, p_route = statistics.median(routing), get_p(routing, 95)
        m_net, p_net = statistics.median(network), get_p(network, 95)
        m_stor, p_stor = statistics.median(storage), get_p(storage, 95)
        m_total, p_total = statistics.median(total), get_p(total, 95)

        # Percentages
        if m_total > 0:
            pct_route = (m_route / m_total) * 100
            pct_net = (m_net / m_total) * 100
            pct_stor = (m_stor / m_total) * 100
        else:
            pct_route = pct_net = pct_stor = 0

        print(f"{'Routing (find_succ)':<25} | {m_route:10.2f} | {p_route:10.2f} | {pct_route:9.1f}%")
        print(f"{'Network RTT':<25} | {m_net:10.2f} | {p_net:10.2f} | {pct_net:9.1f}%")
        print(f"{'Storage Write (LWW)':<25} | {m_stor:10.2f} | {p_stor:10.2f} | {pct_stor:9.1f}%")
        print("-" * 65)
        print(f"{'TOTAL END-TO-END':<25} | {m_total:10.2f} | {p_total:10.2f} | {'100.0%'}")


def main():
    bm = LatencyBenchmark()
    try:
        # 1. Start Environment
        bm.create_ring()

        # 2. Run Healthy Test (Random keys)
        results_healthy = bm.run_requests("Healthy", ITERATIONS)
        bm.print_report("HEALTHY CLUSTER", results_healthy)

        # ---------------------------------------------------------
        # 3. Targeted Degradation
        # ---------------------------------------------------------

        # A. Pick a key we want to break
        target_key = "sensitive_data_key_123"

        # B. Ask the ring: "Who owns this key?"
        # (We use the client's internal logic or a helper to find the successor)
        target_hash = hash_key(target_key)
        result_tuple = bm.client_node.rpc_find_successor(bm.client_node.info, target_hash)
        victim_node = result_tuple[0]

        if victim_node is None:
            print("❌ Critical Error: Could not find owner for target key!")
            return

        victim_port = victim_node.port

        # C. Kill that specific node
        bm.kill_specific_node(victim_port)
        # D. Run Degraded Test IMMEDIATELY on that specific key
        # This guarantees every request hits the dead node or needs rerouting
        results_degraded = bm.run_requests("Degraded", 100, forced_key=target_key)

        bm.print_report("DEGRADED (Targeted Failure)", results_degraded)

        print("\n✅ Benchmark Complete.")

    except KeyboardInterrupt:
        print("\nAborted.")
    finally:
        bm.stop_all()


if __name__ == "__main__":
    main()