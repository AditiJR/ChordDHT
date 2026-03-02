# data_structures.py
from dataclasses import dataclass, asdict

@dataclass
class NodeInfo:
    """Represents a node's network identity."""
    node_id: int
    host: str
    port: int

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_dict(d):
        if d is None: return None
        return NodeInfo(node_id=d['node_id'], host=d['host'], port=d['port'])

@dataclass
class VersionedValue:
    """Represents data with Lamport timestamp for LWW consistency."""
    value: str
    timestamp: int
    node_id: int  # The ID of the node that coordinated the write (tie-breaker)

    def to_dict(self):
        return asdict(self)

    @staticmethod
    def from_dict(d):
        if d is None: return None
        return VersionedValue(
            value=d['value'],
            timestamp=d['timestamp'],
            node_id=d['node_id']
        )