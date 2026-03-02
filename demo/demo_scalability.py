from benchmark import run_benchmark

print(f"\n--- DEMO: SCALABILITY & PERFORMANCE ---")
print("Goal: Show system throughput under increasing load.\n")

print("1. Low Load (1 User)")
run_benchmark(1, 100)

print("\n2. High Load (50 Users)")
run_benchmark(50, 20)

print("\n[ANALYSIS]")
print("Notice how Throughput (req/sec) increases with concurrency,")
print("demonstrating that our threaded server design scales effectively")
print("until lock contention becomes the bottleneck.")