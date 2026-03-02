from test_client import put, get

KEY = "hidden_location"
VALUE = "Found Me!"

print(f"\n--- DEMO: TRANSPARENCY & ROUTING ---")
print("Goal: Client treats any node as the 'Server'.")

print(f"\n1. Sending PUT request to Node A (Port 8000)...")
put(8000, KEY, VALUE)

print(f"2. Sending GET request to Node C (Port 8002)...")
res = get(8002, KEY)

print(f"   Got Response: {res}")

if res.get('value') == VALUE:
    print("\n[SUCCESS] Routing worked! Node 8002 found the data owned by someone else.")
else:
    print("\n[FAIL] Could not locate data.")