import time
from test_client import put, get

KEY = "resilience_data"
VALUE = "This Data Survived!"

print(f"\n--- DEMO: FAULT TOLERANCE & RELIABILITY ---")
print("Goal: Survive the failure of the Owner AND the First Replica.")

# 1. Write Data
print(f"\n1. Writing '{KEY}' to the cluster...")
put(8000, KEY, VALUE)
print("   Write successful.")

# 2. Kill Steps
print("\n[ACTION REQUIRED]")
input("   >>> KILL the Owner (likely Port 8004/Node 50000). Press ENTER when dead...")

print("\n2. Reading from cluster (Replica 1 should answer)...")
res = get(8000, KEY)
print(f"   Result: {res.get('value')}")

print("\n[ACTION REQUIRED]")
input("   >>> KILL the First Successor (likely Port 8000/Node 10000). Press ENTER when dead...")

print("\n3. Reading from cluster (Replica 2 should answer)...")
# Note: We must ask a living node (e.g., 8002)
res = get(8002, KEY)
print(f"   Result: {res.get('value')}")

if res.get('value') == VALUE:
    print("\n[SUCCESS] Data survived double node failure!")
else:
    print("\n[FAIL] Data lost.")