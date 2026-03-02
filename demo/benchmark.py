import os
import sys
import threading
import time
import statistics
import random
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from test_client import put, get  # Import your existing client logic

# Configuration
TARGET_PORT = 8010  # The node we will hammer with requests
KEY_PREFIX = "load_test_"
VALUE_PAYLOAD = "x" * 100  # 100 byte payload


def simulated_user(user_id, request_count, latencies):
    """
    Simulates one user performing sequential operations.
    """
    for i in range(request_count):
        key = f"{KEY_PREFIX}{user_id}_{i}"

        start = time.time()
        try:
            # 50% chance of Write, 50% chance of Read
            if random.random() < 0.5:
                put(TARGET_PORT, key, VALUE_PAYLOAD)
            else:
                get(TARGET_PORT, key)

            # Record latency in seconds
            latencies.append(time.time() - start)
        except Exception as e:
            print(f"Request failed: {e}")


def run_benchmark(concurrent_users, requests_per_user):
    print(f"\n--- Benchmarking with {concurrent_users} Concurrent Users ---")
    threads = []
    latencies = []

    start_time = time.time()

    # Spawn threads
    for i in range(concurrent_users):
        t = threading.Thread(target=simulated_user, args=(i, requests_per_user, latencies))
        threads.append(t)
        t.start()

    # Wait for all to finish
    for t in threads:
        t.join()

    total_time = time.time() - start_time
    total_requests = len(latencies)

    if total_requests == 0:
        print("All requests failed.")
        return

    avg_latency = statistics.mean(latencies)
    throughput = total_requests / total_time

    print(f"Total Requests: {total_requests}")
    print(f"Total Time:     {total_time:.2f}s")
    print(f"Throughput:     {throughput:.2f} req/sec")
    print(f"Avg Latency:    {avg_latency:.4f}s")
    return avg_latency, throughput


if __name__ == "__main__":
    # Test 1: Low Load
    run_benchmark(concurrent_users=1, requests_per_user=50)

    # Test 2: Medium Load
    run_benchmark(concurrent_users=10, requests_per_user=50)

    # Test 3: High Load (Simulate Scalability Limits)
    run_benchmark(concurrent_users=50, requests_per_user=20)