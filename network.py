import json
import time
import urllib.request
import urllib.error
import http.server
import hmac
import hashlib
import threading
from typing import Any, Optional
from config import SECRET_KEY
from data_structures import NodeInfo, VersionedValue


class RPCClient:
    """Handles sending HTTP requests to other nodes."""

    def call(self, target, endpoint, payload=None) -> Optional[Any]:
        url = f"http://{target.host}:{target.port}/{endpoint}"
        payload = payload or {}

        try:
            data_bytes = json.dumps(payload).encode("utf-8")

            # --- SECURITY: SIGNATURE GENERATION ---
            # Hash the payload with the secret key
            signature = hmac.new(SECRET_KEY, data_bytes, hashlib.sha256).hexdigest()

            req = urllib.request.Request(
                url,
                data=data_bytes,
                headers={
                    "Content-Type": "application/json",
                    "X-Signature": signature
                },
                method="POST"
            )

            with urllib.request.urlopen(req, timeout=2) as resp:
                if resp.status == 200:
                    return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            if "Connection refused" in str(e) or "61" in str(e):  # Errno 61 is conn refused
                time.sleep(1.0)
            return None
            return None
        return None


class NodeRequestHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def _send_json(self, code, payload):
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(payload).encode("utf-8"))

    def do_POST(self):
        try:
            # 1. Read Payload
            length = int(self.headers.get("Content-Length", 0))
            body = self.rfile.read(length)

            # --- SECURITY: AUTHENTICATION CHECK ---
            received_signature = self.headers.get("X-Signature")
            expected_signature = hmac.new(SECRET_KEY, body, hashlib.sha256).hexdigest()

            if not received_signature or not hmac.compare_digest(received_signature, expected_signature):
                print(f"[SECURITY] Unauthorized request from {self.client_address}")
                self.send_error(403, "Forbidden: Invalid Signature")
                return

            # 2. Parse Data
            data = json.loads(body.decode("utf-8") or "{}")
            node = self.server.node

            # --- ROUTING LOGIC ---
            if self.path == "/find_successor":
                response_payload = node.handle_find_successor(data["id"])
                self._send_json(200, response_payload)

            elif self.path == "/get_successor_list":
                sl = node.handle_get_successor_list()
                self._send_json(200, {"successor_list": sl})

            elif self.path == "/get_predecessor":
                pred = node.predecessor
                self._send_json(200, {"node": pred.to_dict() if pred else None})

            elif self.path == "/notify":
                # FIX: Clean, single call using static method
                node.notify(NodeInfo.from_dict(data["node"]))
                self._send_json(200, {"status": "ok"})

            elif self.path == "/ping":
                self._send_json(200, {"status": "alive"})


            elif self.path == "/put_versioned":

                key = data["key"]

                vv = VersionedValue.from_dict(data["versioned_value"])

                # --- START TIMER ---

                t_start = time.time()

                # Perform the actual disk/memory write

                node.storage.write(key, vv)

                # --- STOP TIMER ---

                duration_ms = (time.time() - t_start) * 1000

                # Send the duration back in the response

                self._send_json(200, {

                    "status": "ok",

                    "server_processing_ms": duration_ms

                })

            elif self.path == "/get_versioned":
                vv = node.storage.read(data["key"])
                self._send_json(200, {"versioned_value": vv.to_dict() if vv else None})

            elif self.path == "/get_keys_for_new_node":
                keys = node.handle_get_keys_for_new_node(data["new_node_id"])
                self._send_json(200, {"keys": keys})

            elif self.path == "/confirm_keys_received":
                node.storage.delete_keys(data["keys"])
                self._send_json(200, {"status": "ok"})

            elif self.path == "/receive_keys":
                node.storage.bulk_load(data["keys"])
                self._send_json(200, {"status": "ok"})

            elif self.path == "/update_successor":
                node.handle_update_successor(NodeInfo.from_dict(data["node"]))
                self._send_json(200, {"status": "ok"})

            # --- CLIENT API ---
            elif self.path == "/put":
                success = node.client_put(data["key"], data["value"])
                self._send_json(200, {"status": "ok" if success else "failed"})

            elif self.path == "/get":
                val = node.client_get(data["key"])
                self._send_json(200, {"value": val})

            elif self.path == "/leave":
                threading.Thread(target=node.leave).start()
                self._send_json(200, {"status": "leaving"})

            elif self.path == "/lookup_with_hops":
                id_to_find = data.get("id")

                # Call instrumented find_successor
                successor, succ_list, hops = node.local_find_successor(id_to_find, hops=0)

                self._send_json(200, {
                    "successor": successor.to_dict(),
                    "hops": hops
                })

        except Exception as e:
            print(f"Error handling {self.path}: {e}")
            self.send_error(500)

    def do_GET(self):
        print("Get request received", flush=True)
        if self.path == "/status":
            n = self.server.node
            status = {
                "id": n.info.node_id,
                "successor": n.successor.node_id,
                "predecessor": n.predecessor.node_id if n.predecessor else None,
                "fingers": [f.node_id for f in n.fingers],
                "store_count": n.storage.count(),
                "clock": n.storage.get_clock(),
                "keys": list(n.storage.get_all_values().keys())
            }
            self._send_json(200, status)