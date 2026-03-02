import os
import sys
import threading
import time
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from test_client import put, get

KEY = "concurrent_key"
VAL_A = "CLIENT_A_WIN"
VAL_B = "CLIENT_B_WIN"

def client_a():
    print("   [A] Starting Write...")
    put(8010, KEY, VAL_A)
    print("   [A] Write Complete.")

def client_b():
    print("   [B] Starting Write...")
    put(8011, KEY, VAL_B)
    print("   [B] Write Complete.")

print(f"\n--- DEMO: CONCURRENCY & ATOMICITY ---")
print(f"Goal: Two clients write to '{KEY}' simultaneously.")
print("Expectation: One value wins consistently across all nodes. No corrupted state.\n")

# Reset
put(8010, KEY, "INITIAL")

# Run Threads
t1 = threading.Thread(target=client_a)
t2 = threading.Thread(target=client_b)

t1.start()
t2.start()
t1.join()
t2.join()

print("\n--- Verification ---")
# Check all nodes to ensure they agree (Eventual Consistency / Replication check)
v1 = get(8010, KEY)['value']
v2 = get(8011, KEY)['value']
v3 = get(8012, KEY)['value']

print(f"Node 8010 sees: {v1}")
print(f"Node 8011 sees: {v2}")
print(f"Node 8012 sees: {v3}")

if v1 == v2 == v3:
    print("\n[SUCCESS] All nodes consistent! LWW resolved the race.")
else:
    print("\n[FAIL] Data divergence detected.")