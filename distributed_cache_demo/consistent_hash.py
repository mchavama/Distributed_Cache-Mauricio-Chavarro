import hashlib
import bisect
from typing import List, Tuple

class ConsistentHashRing:
    def __init__(self, nodes: List[str] = None, vnodes: int = 100):
        # Number of virtual nodes per real node for better distribution
        self.vnodes = vnodes
        # The ring holds tuples of (hash, node_id)
        self.ring: List[Tuple[int, str]] = []
        # Set of real node IDs
        self.nodes = set()
        # Optionally add initial nodes
        if nodes:
            for n in nodes:
                self.add_node(n)

    @staticmethod
    def _hash(value: str) -> int:
        # Hash a string using MD5 and convert to an integer
        return int(hashlib.md5(value.encode("utf-8")).hexdigest(), 16)

    def add_node(self, node_id: str):
        # Add a node only if it's not already present
        if node_id in self.nodes:
            return
        self.nodes.add(node_id)
        # Add multiple virtual nodes for this node to the ring
        for i in range(self.vnodes):
            h = self._hash(f"{node_id}#{i}")
            bisect.insort(self.ring, (h, node_id))  # Keep ring sorted by hash

    def remove_node(self, node_id: str):
        # Remove node only if it exists
        if node_id not in self.nodes:
            return
        self.nodes.remove(node_id)
        # Remove all virtual nodes for this node from the ring
        self.ring = [(h, n) for (h, n) in self.ring if n != node_id]

    def get_nodes_for_key(self, key: str, n: int = 1) -> List[str]:
        # Return up to n distinct nodes responsible for the given key
        if not self.ring:
            return []
        h = self._hash(key)
        import bisect as _b
        # Find the first node whose hash is >= key's hash
        idx = _b.bisect(self.ring, (h, ""))
        selected = []
        seen = set()
        i = idx
        # Loop around the ring to collect up to n unique nodes
        while len(selected) < n and len(seen) < len(self.nodes):
            node_id = self.ring[i % len(self.ring)][1]
            if node_id not in seen:
                selected.append(node_id)
                seen.add(node_id)
            i += 1
        return selected
