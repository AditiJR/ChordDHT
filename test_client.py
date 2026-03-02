#!/usr/bin/env python3
import hashlib
import hmac
import json
import sys
import requests

# Ensure this matches the key in your config.py
from config import SECRET_KEY


def send_signed_post(url, payload):
    """
    Helper to send a signed POST request.
    We must sign the EXACT bytes we send over the wire.
    """
    # 1. Serialize payload to bytes
    body_bytes = json.dumps(payload).encode("utf-8")

    # 2. Calculate Signature
    # Ensure SECRET_KEY is bytes. If it's str, encode it.
    key = SECRET_KEY if isinstance(SECRET_KEY, bytes) else SECRET_KEY.encode()
    signature = hmac.new(key, body_bytes, hashlib.sha256).hexdigest()

    # 3. Headers
    headers = {
        "Content-Type": "application/json",
        "X-Signature": signature
    }

    # 4. Send request
    try:
        response = requests.post(url, data=body_bytes, headers=headers)
        response.raise_for_status()  # Raise error for 403/500
        return response.json()
    except requests.exceptions.HTTPError as e:
        print(f"HTTP Error: {e}")
        print(f"Response: {response.text}")
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)


def put(port, key, value):
    url = f"http://localhost:{port}/put"
    return send_signed_post(url, {"key": key, "value": value})


def get(port, key):
    url = f"http://localhost:{port}/get"
    return send_signed_post(url, {"key": key})


def status(port):
    # GET requests usually don't have bodies to sign in this implementation
    # But if your status endpoint is protected, you'll need headers.
    # Based on your current network.py, do_GET is open (no auth check).
    url = f"http://localhost:{port}/status"
    body_bytes = b''

    # 2. Calculate Signature
    key = SECRET_KEY if isinstance(SECRET_KEY, bytes) else SECRET_KEY.encode()
    signature = hmac.new(key, body_bytes, hashlib.sha256).hexdigest()

    # 3. Headers
    headers = {
        "X-Signature": signature
    }
    try:
        response = requests.get(url, headers=headers)
        return response.json()
    except Exception as e:
        print(f"Error connecting to node: {e}")
        sys.exit(1)


if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: python test_client.py <port> <command> [args]")
        print("  python test_client.py 8000 put myKey myValue")
        print("  python test_client.py 8000 get myKey")
        print("  python test_client.py 8000 status")
        sys.exit(1)

    port = int(sys.argv[1])
    cmd = sys.argv[2]

    if cmd == "put":
        if len(sys.argv) < 5:
            print("Error: PUT requires key and value")
            sys.exit(1)
        result = put(port, sys.argv[3], sys.argv[4])
        print(f"PUT result: {result}")

    elif cmd == "get":
        if len(sys.argv) < 4:
            print("Error: GET requires key")
            sys.exit(1)
        result = get(port, sys.argv[3])
        # pretty print the result
        print(f"GET result: {result}")

    elif cmd == "status":
        result = status(port)
        print(json.dumps(result, indent=2))

    else:
        print(f"Unknown command: {cmd}")