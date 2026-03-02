#!/usr/bin/env python3
"""
Routing Efficiency Benchmark
Measures average routing hops vs ring size
"""
import hashlib
import hmac
import subprocess
import time
import requests
import random
import json
import math
from typing import List, Dict
import matplotlib.pyplot as plt
import numpy as np

from config import SECRET_KEY


class RoutingBenchmark:
    def __init__(self):
        self.processes = []
        self.base_port = 10000

    def start_node(self, node_id: int, port: int, bootstrap: str = None):
        """Start a single Chord node."""
        cmd = ["python", "../main.py", "--id", str(node_id), "--port", str(port)]
        if bootstrap:
            cmd.extend(["--bootstrap", bootstrap])

        process = subprocess.Popen(
            cmd,
            stdout=None, #subprocess.DEVNULL
            stderr=None
        )
        self.processes.append(process)
        return process

    def stop_all_nodes(self):
        """Stop all running nodes."""
        for proc in self.processes:
            proc.terminate()

        for proc in self.processes:
            proc.wait(timeout=5)

        self.processes = []

    def create_ring(self, num_nodes: int) -> List[int]:
        """Create a Chord ring with num_nodes nodes."""
        print(f"Creating ring with {num_nodes} nodes...")

        # Generate evenly distributed node IDs
        id_space = 65536
        node_ids = [int((id_space / num_nodes) * i) for i in range(num_nodes)]

        # Start bootstrap node
        bootstrap_id = node_ids[0]
        bootstrap_port = self.base_port
        self.start_node(bootstrap_id, bootstrap_port)

        # Wait for bootstrap to be ready
        time.sleep(2)

        # Start remaining nodes
        for i, node_id in enumerate(node_ids[1:], 1):
            port = self.base_port + i
            self.start_node(node_id, port, f"localhost:{bootstrap_port}")
            time.sleep(0.5)  # Stagger joins

        # Wait for ring to stabilize
        stabilization_time = max(5, num_nodes * 0.5)
        print(f"Waiting {stabilization_time}s for stabilization...")
        time.sleep(stabilization_time)

        return node_ids

    def measure_routing_hops(self, num_nodes: int, num_lookups: int = 100) -> Dict:
        """
        Measure average routing hops for a ring of given size.

        Args:
            num_nodes: Number of nodes in the ring
            num_lookups: Number of random lookups to perform

        Returns:
            Dictionary with average hops and distribution
        """
        node_ids = self.create_ring(num_nodes)

        print(f"Performing {num_lookups} random lookups...")

        # Perform random lookups from random starting nodes
        all_hops = []

        for i in range(num_lookups):
            # Random starting node
            start_node_idx = random.randint(0, num_nodes - 1)
            start_port = self.base_port + start_node_idx

            # Random target key
            target_key = random.randint(0, 65535)

            try:
                # Perform lookup with instrumentation
                url = f"http://localhost:{start_port}/lookup_with_hops"
                key = SECRET_KEY if isinstance(SECRET_KEY, bytes) else SECRET_KEY.encode()
                body = {"id": target_key}
                body_bytes =  json.dumps(body).encode("utf-8")
                signature = hmac.new(key, body_bytes, hashlib.sha256).hexdigest()
                headers = {
                    "X-Signature": signature
                }
                response = requests.post(
                    url,
                    json=body,
                    timeout=5,
                    headers=headers
                )

                if response.status_code == 200:
                    data = response.json()
                    hops = data.get('hops', 0)
                    all_hops.append(hops)
            except Exception as e:
                print(f"Lookup {i} failed: {e}")

        # Calculate statistics
        if not all_hops:
            return {'avg_hops': 0, 'hops': []}

        avg_hops = sum(all_hops) / len(all_hops)

        result = {
            'num_nodes': num_nodes,
            'avg_hops': avg_hops,
            'min_hops': min(all_hops),
            'max_hops': max(all_hops),
            'median_hops': sorted(all_hops)[len(all_hops) // 2],
            'hops': all_hops
        }

        print(f"Results: avg={avg_hops:.2f}, min={result['min_hops']}, max={result['max_hops']}")

        self.stop_all_nodes()
        time.sleep(2)  # Wait for cleanup

        return result

    def run_full_benchmark(self, ring_sizes: List[int] = None, lookups_per_size: int = 100):
        """
        Run complete benchmark across multiple ring sizes.

        Args:
            ring_sizes: List of ring sizes to test
            lookups_per_size: Number of lookups per ring size

        Returns:
            List of results for each ring size
        """
        if ring_sizes is None:
            ring_sizes = [4, 8, 16, 32, 64]

        results = []

        for size in ring_sizes:
            print(f"\n{'=' * 60}")
            print(f"Testing ring size: {size} nodes")
            print(f"{'=' * 60}")

            result = self.measure_routing_hops(size, lookups_per_size)
            result['theoretical_hops'] = math.log2(size)
            results.append(result)

        return results

    def plot_results(self, results: List[Dict], save_path: str = "routing_efficiency.png"):
        """Generate plots from benchmark results."""

        # Extract data
        ring_sizes = [r['num_nodes'] for r in results]
        avg_hops = [r['avg_hops'] for r in results]
        theoretical = [r['theoretical_hops'] for r in results]
        min_hops = [r['min_hops'] for r in results]
        max_hops = [r['max_hops'] for r in results]

        # Create figure with two subplots
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5))

        # Plot 1: Average hops vs ring size
        ax1.plot(ring_sizes, avg_hops, 'o-', label='Measured (avg)',
                 linewidth=2, markersize=8, color='blue')
        ax1.plot(ring_sizes, theoretical, 's--', label='Theoretical log₂(N)',
                 linewidth=2, markersize=8, color='red', alpha=0.7)
        ax1.fill_between(ring_sizes, min_hops, max_hops, alpha=0.2, color='blue',
                         label='Min-Max range')

        ax1.set_xlabel('Ring Size (nodes)', fontsize=12)
        ax1.set_ylabel('Routing Hops', fontsize=12)
        ax1.set_title('Routing Efficiency: O(log N) Verification', fontsize=14, fontweight='bold')
        ax1.legend(fontsize=10)
        ax1.grid(True, alpha=0.3)
        ax1.set_xscale('log', base=2)

        # Add overhead percentage annotations
        for i, (size, avg, theo) in enumerate(zip(ring_sizes, avg_hops, theoretical)):
            overhead = ((avg - theo) / theo) * 100
            ax1.annotate(f'{overhead:+.1f}%',
                         xy=(size, avg),
                         xytext=(10, -10),
                         textcoords='offset points',
                         fontsize=8,
                         color='darkgreen' if overhead < 0 else 'darkred')

        # Plot 2: Hop distribution for largest ring
        largest_result = results[-1]
        hops_data = largest_result['hops']

        ax2.hist(hops_data, bins=range(min(hops_data), max(hops_data) + 2),
                 alpha=0.7, color='skyblue', edgecolor='black')
        ax2.axvline(largest_result['avg_hops'], color='red', linestyle='--',
                    linewidth=2, label=f"Mean: {largest_result['avg_hops']:.2f}")
        ax2.axvline(largest_result['theoretical_hops'], color='green', linestyle='--',
                    linewidth=2, label=f"Theoretical: {largest_result['theoretical_hops']:.2f}")

        ax2.set_xlabel('Number of Hops', fontsize=12)
        ax2.set_ylabel('Frequency', fontsize=12)
        ax2.set_title(f'Hop Distribution (N={largest_result["num_nodes"]})',
                      fontsize=14, fontweight='bold')
        ax2.legend(fontsize=10)
        ax2.grid(True, alpha=0.3, axis='y')

        plt.tight_layout()
        plt.savefig(save_path, dpi=300, bbox_inches='tight')
        print(f"\nPlot saved to: {save_path}")

        return fig

    def generate_report(self, results: List[Dict], output_file: str = "routing_report.txt"):
        """Generate text report of results."""

        with open(output_file, 'w') as f:
            f.write("=" * 70 + "\n")
            f.write("ROUTING EFFICIENCY BENCHMARK REPORT\n")
            f.write("=" * 70 + "\n\n")

            # Summary table
            f.write("Summary Results:\n")
            f.write("-" * 70 + "\n")
            f.write(f"{'Ring Size':>10} | {'Avg Hops':>10} | {'Theoretical':>12} | {'Overhead':>10}\n")
            f.write("-" * 70 + "\n")

            for r in results:
                overhead = ((r['avg_hops'] - r['theoretical_hops']) / r['theoretical_hops']) * 100
                f.write(f"{r['num_nodes']:>10} | {r['avg_hops']:>10.2f} | "
                        f"{r['theoretical_hops']:>12.2f} | {overhead:>9.1f}%\n")

            f.write("-" * 70 + "\n\n")

            # Detailed statistics
            f.write("Detailed Statistics:\n")
            f.write("-" * 70 + "\n")

            for r in results:
                f.write(f"\nRing Size: {r['num_nodes']} nodes\n")
                f.write(f"  Average Hops:    {r['avg_hops']:.2f}\n")
                f.write(f"  Median Hops:     {r['median_hops']:.2f}\n")
                f.write(f"  Min Hops:        {r['min_hops']}\n")
                f.write(f"  Max Hops:        {r['max_hops']}\n")
                f.write(f"  Theoretical:     {r['theoretical_hops']:.2f}\n")
                f.write(f"  Efficiency:      {(r['theoretical_hops'] / r['avg_hops'] * 100):.1f}%\n")

        print(f"\nReport saved to: {output_file}")


def main():
    """Main benchmark execution."""

    print("=" * 70)
    print("CHORD DHT ROUTING EFFICIENCY BENCHMARK")
    print("=" * 70)
    print()

    # Configuration
    ring_sizes = [4, 8, 16]  # Test these ring sizes
    lookups_per_size = 50  # Number of lookups per ring size

    # Run benchmark
    benchmark = RoutingBenchmark()

    try:
        results = benchmark.run_full_benchmark(ring_sizes, lookups_per_size)

        # Generate outputs
        benchmark.plot_results(results)
        benchmark.generate_report(results)

        # Print summary
        print("\n" + "=" * 70)
        print("BENCHMARK COMPLETE")
        print("=" * 70)
        print("\nKey Findings:")
        for r in results:
            overhead = ((r['avg_hops'] - r['theoretical_hops']) / r['theoretical_hops']) * 100
            print(f"  N={r['num_nodes']:3d}: {r['avg_hops']:.2f} hops "
                  f"(theoretical: {r['theoretical_hops']:.2f}, {overhead:+.1f}%)")

    finally:
        # Cleanup
        benchmark.stop_all_nodes()
        print("\nAll nodes stopped.")


if __name__ == "__main__":
    main()