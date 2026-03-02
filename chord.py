import threading
import time
import hashlib
from typing import List, Tuple, Optional, Dict

from config import M_BITS, ID_SPACE, REPLICATION_FACTOR, W, R
from data_structures import NodeInfo, VersionedValue
from storage import StorageEngine
from network import RPCClient


def hash_key(key: str) -> int:
    h = hashlib.sha1(key.encode("utf-8")).hexdigest()
    return int(h, 16) % ID_SPACE


def is_between(test_id: int, start: int, end: int, inclusive_right: bool = True) -> bool:
    if start == end: return True
    if start < end:
        return start < test_id <= end if inclusive_right else start < test_id < end
    else:
        return start < test_id or test_id <= end if inclusive_right else start < test_id or test_id < end


class ChordNode:
    def __init__(self, info: NodeInfo):
        self.info = info
        self.storage = StorageEngine()
        self.rpc = RPCClient()

        # Chord State
        self.successor: NodeInfo = info
        self.predecessor: Optional[NodeInfo] = None
        self.successor_list: List[NodeInfo] = []
        self.fingers: List[NodeInfo] = [info] * M_BITS
        self.next_finger_to_fix = 0

        self.lock = threading.Lock()
        self.running = True
        self.routing_metrics = {
            'total_lookups': 0,
            'total_hops': 0,
            'hop_distribution': {}
        }

        # Start Threads
        threading.Thread(target=self.stabilize_loop, daemon=True).start()
        threading.Thread(target=self.fix_fingers_loop, daemon=True).start()
        threading.Thread(target=self.check_predecessor_loop, daemon=True).start()

    # --- WRAPPERS (SMART ROUTING) ---

    def rpc_find_successor(self, target: NodeInfo, id_to_find: int) -> Tuple[Optional[NodeInfo], List[NodeInfo], int]:
        if target.node_id == self.info.node_id:
            result = self.local_find_successor(id_to_find)
            return result[0], result[1], result[2]

        resp = self.rpc.call(target, "find_successor", {"id": id_to_find})
        if resp and "node" in resp:
            n = NodeInfo.from_dict(resp["node"])
            l = [NodeInfo.from_dict(d) for d in resp.get("successor_list", [])]
            remote_hops = resp.get("hops", 0)  # Extract hops
            return n, l, remote_hops

        return None, [], 0

    def rpc_get_predecessor(self, target: NodeInfo) -> Optional[NodeInfo]:
        if target.node_id == self.info.node_id:
            with self.lock: return self.predecessor

        resp = self.rpc.call(target, "get_predecessor")
        return NodeInfo.from_dict(resp["node"]) if resp and resp.get("node") else None

    def record_routing_metrics(self, hops: int):
        """Record routing hop statistics."""
        with self.lock:
            self.routing_metrics['total_lookups'] += 1
            self.routing_metrics['total_hops'] += hops

            if hops not in self.routing_metrics['hop_distribution']:
                self.routing_metrics['hop_distribution'][hops] = 0
            self.routing_metrics['hop_distribution'][hops] += 1

    def get_routing_stats(self):
        """Get routing statistics."""
        with self.lock:
            if self.routing_metrics['total_lookups'] == 0:
                return {'avg_hops': 0, 'distribution': {}}

            avg_hops = self.routing_metrics['total_hops'] / self.routing_metrics['total_lookups']
            return {
                'avg_hops': avg_hops,
                'total_lookups': self.routing_metrics['total_lookups'],
                'distribution': dict(self.routing_metrics['hop_distribution'])
            }

    def rpc_get_successor_list(self, target: NodeInfo) -> List[NodeInfo]:
        if target.node_id == self.info.node_id:
            # FIX: Return actual objects for local call
            with self.lock:
                return list(self.successor_list)

        resp = self.rpc.call(target, "get_successor_list")
        if resp and "successor_list" in resp:
            return [NodeInfo.from_dict(d) for d in resp["successor_list"]]
        return []

    def rpc_notify(self, target: NodeInfo, potential_pred: NodeInfo):
        if target.node_id == self.info.node_id:
            self.notify(potential_pred)
        else:
            self.rpc.call(target, "notify", {"node": potential_pred.to_dict()})

    def rpc_put_versioned(self, target: NodeInfo, key: str, vv: VersionedValue) -> Tuple[bool, float]:
        if target.node_id == self.info.node_id:
            # Local write? Measure it directly.
            t0 = time.time()
            self.storage.write(key, vv)
            return True, (time.time() - t0) * 1000

        # Remote write
        resp = self.rpc.call(target, "put_versioned", {"key": key, "versioned_value": vv.to_dict()})

        if resp is not None and resp.get("status") == "ok":
            # Extract server-side time, default to 0 if missing
            server_ms = resp.get("server_processing_ms", 0.0)
            return True, server_ms

        return False, 0.0

    def rpc_get_versioned(self, target: NodeInfo, key: str) -> Tuple[Optional[VersionedValue], bool]:
        if target.node_id == self.info.node_id:
            return self.storage.read(key), True

        resp = self.rpc.call(target, "get_versioned", {"key": key})
        if resp is None: return None, False

        vv_dict = resp.get("versioned_value")
        return (VersionedValue.from_dict(vv_dict), True) if vv_dict else (None, True)

    def rpc_get_keys_for_new_node(self, target: NodeInfo, new_node_id: int) -> Dict[str, dict]:
        if target.node_id == self.info.node_id:
            return self.handle_get_keys_for_new_node(new_node_id)

        resp = self.rpc.call(target, "get_keys_for_new_node", {"new_node_id": new_node_id})
        return resp["keys"] if resp and "keys" in resp else {}

    def rpc_confirm_keys_received(self, target: NodeInfo, keys: List[str]):
        if target.node_id == self.info.node_id:
            self.storage.delete_keys(keys)
        else:
            self.rpc.call(target, "confirm_keys_received", {"keys": keys})

    def rpc_transfer_keys(self, target: NodeInfo, keys_data: Dict[str, dict]):
        if target.node_id == self.info.node_id:
            self.storage.bulk_load(keys_data)
        else:
            self.rpc.call(target, "receive_keys", {"keys": keys_data})

    def rpc_ping(self, target: NodeInfo) -> bool:
        if target.node_id == self.info.node_id: return True
        resp = self.rpc.call(target, "ping")
        return resp is not None and resp.get("status") == "alive"

    def rpc_update_successor(self, target: NodeInfo, new_succ: NodeInfo):
        if target.node_id == self.info.node_id:
            self.handle_update_successor(new_succ)
        else:
            self.rpc.call(target, "update_successor", {"node": new_succ.to_dict()})

    # --- COORDINATOR (CLIENT) OPS ---

    def reconcile_successor(self):
        """
        Called when self.successor is dead.
        Scans successor_list for the first live node to replace the dead one.
        """
        with self.lock:
            dead_id = self.successor.node_id
            # Start from index 1 (skip current dead successor)
            for backup_node in self.successor_list[1:]:
                if self.rpc_ping(backup_node):
                    print(f"[RECOVERY] Successor {dead_id} died. Promoted {backup_node.node_id}.")
                    self.successor = backup_node
                    self.fingers[0] = backup_node

                    # Update list: remove all nodes up to and including the dead one
                    try:
                        idx = self.successor_list.index(backup_node)
                        self.successor_list = self.successor_list[idx:]
                    except ValueError:
                        self.successor_list = [backup_node]
                    return

            # If we get here, EVERYONE in the list is dead.
            print("[CRITICAL] All successors dead. Reverting to self-ring.")
            self.successor = self.info
            self.fingers[0] = self.info
            self.successor_list = [self.info]

    def client_put_with_stats(self, key: str, value: str) -> dict:
        """
        Benchmark-only version of PUT that breaks down latency components.
        """
        stats = {
            "total_ms": 0,
            "routing_ms": 0,
            "network_ms": 0,  # Pure network travel time
            "storage_ms": 0,  # Time spent writing on remote nodes
            "status": "failed"
        }

        t_start = time.time()

        # 1. ROUTING PHASE
        key_hash = hash_key(key)
        owner, replica_list, hops = self.rpc_find_successor(self.info, key_hash)

        t_routing = time.time()
        stats["routing_ms"] = (t_routing - t_start) * 1000

        if not owner:
            stats["total_ms"] = (time.time() - t_start) * 1000
            return stats

        # 2. REPLICATION PHASE
        # Deduplicate targets
        raw_list = [owner] + replica_list
        seen = set()
        targets = []
        for n in raw_list:
            if n.node_id not in seen:
                targets.append(n)
                seen.add(n.node_id)
        targets = targets[:REPLICATION_FACTOR]

        ts = self.storage.increment_clock()
        vv = VersionedValue(value, ts, self.info.node_id)

        acks = 0
        cumulative_server_time = 0.0

        t_repl_start = time.time()

        for target in targets:
            # Capture tuple: (success, server_time)
            success, s_time = self.rpc_put_versioned(target, key, vv)
            if success:
                acks += 1
                cumulative_server_time += s_time

        t_repl_end = time.time()
        total_repl_time = (t_repl_end - t_repl_start) * 1000

        # 3. CALCULATE COMPONENTS
        # Average storage time per replica (e.g. if we wrote to 3 nodes)
        if acks > 0:
            stats["storage_ms"] = cumulative_server_time / acks

        # Network is whatever is left over (Total Repl Time - Storage Time)
        stats["network_ms"] = max(0, total_repl_time - cumulative_server_time)

        stats["total_ms"] = (time.time() - t_start) * 1000
        stats["status"] = "ok" if acks >= W else "failed"

        return stats

    def client_put(self, key: str, value: str) -> bool:
        key_hash = hash_key(key)
        owner, replica_list, hops = self.rpc_find_successor(self.info, key_hash)
        if not owner: return False
        self.record_routing_metrics(hops)
        # Build Targets
        raw_list = [owner] + replica_list
        seen = set()
        targets = []
        for n in raw_list:
            if n.node_id not in seen:
                targets.append(n)
                seen.add(n.node_id)
        targets = targets[:REPLICATION_FACTOR]

        ts = self.storage.increment_clock()
        vv = VersionedValue(value, ts, self.info.node_id)

        acks = 0
        for target in targets:
            if self.rpc_put_versioned(target, key, vv):
                acks += 1

        return acks >= W

    def client_get(self, key: str) -> Optional[str]:
        key_hash = hash_key(key)
        owner, replica_list, hops = self.rpc_find_successor(self.info, key_hash)
        if not owner: return None
        self.record_routing_metrics(hops)
        raw_list = [owner] + replica_list
        seen = set()
        targets = []
        for n in raw_list:
            if n.node_id not in seen:
                targets.append(n)
                seen.add(n.node_id)
        targets = targets[:REPLICATION_FACTOR]

        responses = []
        success_count = 0

        for target in targets:
            vv, ok = self.rpc_get_versioned(target, key)
            if ok:
                success_count += 1
                responses.append((target, vv))
            if success_count >= R: break

        if success_count < R: return None

        valid = [x for x in responses if x[1] is not None]
        if not valid: return None

        best_node, best_vv = max(valid, key=lambda x: (x[1].timestamp, x[1].node_id))

        # Read Repair (Async)
        for node, vv in responses:
            needs_repair = False
            if vv is None:
                needs_repair = True
            elif (vv.timestamp, vv.node_id) < (best_vv.timestamp, best_vv.node_id):
                needs_repair = True

            if needs_repair:
                threading.Thread(target=self.rpc_put_versioned, args=(node, key, best_vv)).start()

        return best_vv.value

    # --- HANDLERS FOR SERVER LOGIC ---

    def handle_find_successor(self, id_to_find: int) -> dict:
        node, s_list, remote_hops = self.local_find_successor(id_to_find)
        return {
            "node": node.to_dict(),
            "successor_list": [n.to_dict() for n in s_list],
            "hops": remote_hops
        }

    def handle_get_successor_list(self) -> List[dict]:
        with self.lock:
            return [n.to_dict() for n in self.successor_list]

    def handle_get_keys_for_new_node(self, new_node_id: int) -> Dict[str, dict]:
        with self.lock:
            pred_id = self.predecessor.node_id if self.predecessor else self.info.node_id
        return self.storage.export_keys_in_range(pred_id, new_node_id, hash_key)

    def handle_update_successor(self, node: NodeInfo):
        with self.lock:
            self.successor = node
            self.fingers[0] = node

    # --- CHORD ROUTING ---

    def local_find_successor(self, id_to_find: int, hops: int = 0) -> Tuple[NodeInfo, List[NodeInfo], int]:
        with self.lock:
            if is_between(id_to_find, self.info.node_id, self.successor.node_id, inclusive_right=True):
                return self.successor, self.successor_list, hops  # Found it locally

            n0 = self.closest_preceding_node(id_to_find)

        if n0.node_id == self.info.node_id:
            return self.successor, self.successor_list, hops

        # Recursive step: ask n0 to find it
        # NEW: Capture the remote_hops returned by n0
        succ, succ_list, remote_hops = self.rpc_find_successor(n0, id_to_find)

        if succ is None:
            return self.successor, self.successor_list, hops

        # KEY FIX: Total hops = (1 hop to get to n0) + (n0's internal hops)
        return succ, succ_list, hops + 1 + remote_hops

    def closest_preceding_node(self, id_to_find: int) -> NodeInfo:
        for i in range(M_BITS - 1, -1, -1):
            finger = self.fingers[i]
            if is_between(finger.node_id, self.info.node_id, id_to_find, inclusive_right=False):
                return finger
        return self.info

    # --- MAINTENANCE ---

    def join(self, host: str, port: int):
        print(f"[JOIN] Bootstrap via {host}:{port}")
        bs = NodeInfo(0, host, port)
        succ, a, _ = self.rpc_find_successor(bs, self.info.node_id)
        if succ:
            with self.lock:
                self.successor = succ
                self.fingers[0] = succ
                self.successor_list = [succ]

            keys = self.rpc_get_keys_for_new_node(self.successor, self.info.node_id)
            if keys:
                self.storage.bulk_load(keys)
                self.rpc_confirm_keys_received(self.successor, list(keys.keys()))
                print(f"[JOIN] Received {len(keys)} keys")
        else:
            print("[JOIN] Failed to find successor.")

    def stabilize_loop(self):
        while self.running:
            self.stabilize()
            time.sleep(1.0)

    def stabilize(self):
        with self.lock:
            succ = self.successor

        # --- DEAD SUCCESSOR CHECK ---
        if succ.node_id != self.info.node_id:
            if not self.rpc_ping(succ):
                print(f"[STABILIZE] Successor {succ.node_id} is dead, reconciling...")
                self.reconcile_successor()
                return  # Stop this round, retry next cycle
        # ----------------------------

        # 1. Check Predecessor of Successor
        x = self.rpc_get_predecessor(succ)
        if x:
            if is_between(x.node_id, self.info.node_id, succ.node_id, inclusive_right=False):
                # NEW: Verify x is alive before promoting it
                if x.node_id == self.info.node_id or self.rpc_ping(x):
                    with self.lock:
                        self.successor = x
                        self.fingers[0] = x
                    succ = x
                else:
                    print(f"[STABILIZE] Ignoring dead predecessor suggestion: {x.node_id}")

        # 2. Notify Successor
        self.rpc_notify(succ, self.info)

        # 3. Update Successor List
        remote_list = self.rpc_get_successor_list(succ)

        with self.lock:
            new_list = [succ] + remote_list
            unique_list = []
            seen = {self.info.node_id}
            for n in new_list:
                if n.node_id not in seen:
                    unique_list.append(n)
                    seen.add(n.node_id)
            self.successor_list = unique_list[:REPLICATION_FACTOR]

    def notify(self, node: NodeInfo):
        # BUG FIX: Self-notify check (Single Node Ring)
        if node.node_id == self.info.node_id: return

        should_transfer = False
        keys_to_transfer = {}

        with self.lock:
            if (self.predecessor is None or
                    is_between(node.node_id, self.predecessor.node_id, self.info.node_id, inclusive_right=False)):
                old_pred_id = self.predecessor.node_id if self.predecessor else self.info.node_id
                self.predecessor = node
                should_transfer = True

                keys_to_transfer = self.storage.export_keys_in_range(old_pred_id, node.node_id, hash_key)

        if should_transfer and keys_to_transfer:
            self.rpc_transfer_keys(node, keys_to_transfer)
            self.storage.delete_keys(list(keys_to_transfer.keys()))

    def check_predecessor_loop(self):
        while self.running:
            time.sleep(2.0)
            with self.lock:
                pred = self.predecessor
            if pred and not self.rpc_ping(pred):
                with self.lock: self.predecessor = None

    def fix_fingers_loop(self):
        while self.running:
            self.next_finger_to_fix = (self.next_finger_to_fix + 1) % M_BITS
            idx = self.next_finger_to_fix
            target = (self.info.node_id + (2 ** idx)) % ID_SPACE
            succ, a, _ = self.rpc_find_successor(self.info, target)
            if succ:
                with self.lock: self.fingers[idx] = succ
            time.sleep(1.0)

    def leave(self):
        self.running = False
        with self.lock:
            succ = self.successor
            pred = self.predecessor
            data = self.storage.export_data()

        if succ and succ.node_id != self.info.node_id:
            self.rpc_transfer_keys(succ, data)
            if pred:
                self.rpc_notify(succ, pred)
                self.rpc_update_successor(pred, succ)