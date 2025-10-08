from __future__ import annotations
import time
import threading
from typing import Dict, Optional, Tuple, Any, List
from dataclasses import dataclass, field

from consistent_hash import ConsistentHashRing

@dataclass
class Entry:
    value: Any
    ttl: Optional[float] = None
    created_at: float = field(default_factory=lambda: time.time())
    version: int = 0
    expires_at: Optional[float] = None

    def is_expired(self) -> bool:
        # Returns True if the entry has an expiration time and it's in the past
        return self.expires_at is not None and time.time() >= self.expires_at

class CacheNode:
    def __init__(self, node_id: str):
        self.node_id = node_id
        self.store: Dict[str, Entry] = {}  # Local key-value store
        self.clock = 0  # Logical clock for versioning
        self.lock = threading.RLock()  # Reentrant lock for thread safety

    def _tick(self) -> int:
        # Advances the logical clock and returns the new value
        with self.lock:
            self.clock += 1
            return self.clock

    def set_local(self, key: str, value: Any, ttl: Optional[float] = None, version: Optional[int] = None):
        # Sets a value locally, respecting versioning and TTL
        with self.lock:
            now = time.time()
            if version is None:
                version = self._tick()  # Use logical clock if no version provided
            expires_at = (now + ttl) if ttl else None
            prev = self.store.get(key)
            # Only update if new or version is newer/equal
            if prev is None or version >= prev.version:
                self.store[key] = Entry(value=value, ttl=ttl, created_at=now, version=version, expires_at=expires_at)

    def get_local(self, key: str) -> Optional[Tuple[Any, Entry]]:
        # Gets a value locally, removing it if expired
        with self.lock:
            e = self.store.get(key)
            if e is None or e.is_expired():
                if e and e.is_expired():
                    del self.store[key]  # Clean up expired entries
                return None
            return (e.value, e)

    def delete_local(self, key: str, version: Optional[int] = None):
        # Marks a key as deleted locally, using versioning
        with self.lock:
            if version is None:
                version = self._tick()
            prev = self.store.get(key)
            # Only delete if new or version is newer/equal
            if prev is None or version >= prev.version:
                # Set value to None and expiration in the past to mark as deleted
                self.store[key] = Entry(value=None, ttl=0, version=version, expires_at=time.time() - 1)

class DistributedCache:
    def __init__(self, node_ids: List[str], replication: int = 2, R: int = 1, W: int = 2):
        # replication: number of nodes to store each key
        # R: minimum reads required for consistency
        # W: minimum writes required for consistency
        assert replication >= 1
        assert W <= replication and R <= replication
        self.nodes: Dict[str, CacheNode] = {nid: CacheNode(nid) for nid in node_ids}
        self.ring = ConsistentHashRing(node_ids, vnodes=100)  # Consistent hashing for node assignment
        self.replication = replication
        self.R = R
        self.W = W

    def _replicas_for(self, key: str) -> List[CacheNode]:
        # Returns the list of nodes responsible for a key
        ids = self.ring.get_nodes_for_key(key, self.replication)
        return [self.nodes[i] for i in ids]

    def set(self, key: str, value: Any, ttl: Optional[float] = None) -> bool:
        # Sets a value on all replicas, using a timestamp-based version
        version = int(time.time() * 1e6)  # Microsecond timestamp for versioning
        acks = 0
        for node in self._replicas_for(key):
            node.set_local(key, value, ttl=ttl, version=version)
            acks += 1
        # Returns True if enough replicas acknowledged the write
        return acks >= self.W

    def get(self, key: str) -> Optional[Any]:
        # Reads from all replicas, repairs stale ones, returns latest value if enough responses
        replicas = self._replicas_for(key)
        results: List[Tuple[Any, Entry, CacheNode]] = []
        for node in replicas:
            r = node.get_local(key)
            if r is not None:
                val, entry = r
                results.append((val, entry, node))

        if not results:
            return None  # Key not found

        # Pick the value with the highest version (latest)
        best_val, best_entry, _ = max(results, key=lambda t: t[1].version)

        # Read repair: update stale replicas with the latest value
        for (_, entry, node) in results:
            if entry.version < best_entry.version:
                node.set_local(
                    key,
                    best_val,
                    ttl=(best_entry.expires_at - time.time()) if best_entry.expires_at else None,
                    version=best_entry.version
                )

        # Return value only if enough replicas responded
        if len(results) >= self.R:
            return best_val
        return None

    def delete(self, key: str) -> bool:
        # Deletes a key from all replicas, using a timestamp-based version
        version = int(time.time() * 1e6)
        acks = 0
        for node in self._replicas_for(key):
            node.delete_local(key, version=version)
            acks += 1
        # Returns True if enough replicas acknowledged the delete
        return acks >= self.W
