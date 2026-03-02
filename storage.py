import threading
from typing import Dict, Optional, List
from data_structures import VersionedValue


class StorageEngine:
    def __init__(self):
        self._store: Dict[str, VersionedValue] = {}
        self._clock = 0
        self._lock = threading.Lock()

    def increment_clock(self, received_time: int = 0) -> int:
        """Updates Lamport clock and returns the new value."""
        with self._lock:
            if received_time > 0:
                self._clock = max(self._clock, received_time) + 1
            else:
                self._clock += 1
            return self._clock

    def get_clock(self) -> int:
        with self._lock:
            return self._clock

    def read(self, key: str) -> Optional[VersionedValue]:
        with self._lock:
            return self._store.get(key)

    def write(self, key: str, value: VersionedValue) -> bool:
        """
        Applies Last-Write-Wins (LWW) logic.
        Returns True if the write was applied, False if it was stale.
        """
        # Always update clock on receive
        self.increment_clock(value.timestamp)

        with self._lock:
            existing = self._store.get(key)
            should_update = False

            if existing is None:
                should_update = True
            elif value.timestamp > existing.timestamp:
                should_update = True
            elif value.timestamp == existing.timestamp:
                # Tie-breaker: higher node_id wins
                if value.node_id > existing.node_id:
                    should_update = True

            if should_update:
                self._store[key] = value
                return True
            return False

    def export_keys_in_range(self, start_id: int, end_id: int, hash_func) -> Dict[str, dict]:
        """Exports keys that fall within (start, end]."""

        # Helper to handle wrap-around logic for range checks
        def is_in_range(tid, s, e):
            if s == e: return True
            if s < e: return s < tid <= e
            return s < tid or tid <= e

        export = {}
        with self._lock:
            # Iterate copy of keys to avoid locking issues during delete
            for key, vv in list(self._store.items()):
                k_id = hash_func(key)
                if is_in_range(k_id, start_id, end_id):
                    export[key] = vv.to_dict()
        return export

    def delete_keys(self, keys: List[str]):
        with self._lock:
            for k in keys:
                if k in self._store:
                    del self._store[k]

    def bulk_load(self, data: Dict[str, dict]):
        """Imports a dictionary of {key: versioned_value_dict}."""
        with self._lock:
            for k, v_dict in data.items():
                vv = VersionedValue.from_dict(v_dict)
                # We simply overwrite here, or you could apply LWW check
                self._store[k] = vv
                # Sync clock
                self._clock = max(self._clock, vv.timestamp)
# Add this to StorageEngine class in storage.py
    def export_data(self) -> Dict[str, dict]:
        """Export all stored data as a dictionary (used for Leave)."""
        with self._lock:
            # Create a copy of the data serialized as dicts
            return {k: v.to_dict() for k, v in self._store.items()}

    def count(self) -> int:
        """Returns the number of keys currently stored."""
        with self._lock:
            return len(self._store)

    def get_all_values(self):
        return self._store