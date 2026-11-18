"""
Merkle-DAG Causal Vector Tree for autonomous AI agent swarms.
Provides cryptographic causal ordering, fork detection, and Merkle root verification.
"""

from __future__ import annotations
import hashlib
import json
import time
from typing import Dict, List, Set, Optional, Any, Tuple


def sha256_digest(data: bytes | str) -> str:
    """Compute hex SHA-256 digest of bytes or string."""
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


class MerkleDAGNode:
    """
    An immutable causal block in the Merkle-DAG.
    Each block cryptographically seals its parents, author, sequence, vector clock, and payload.
    """

    def __init__(
        self,
        author_id: str,
        sequence: int,
        parent_hashes: List[str],
        vector_clock: Dict[str, int],
        operation: Dict[str, Any],
        timestamp: Optional[float] = None,
        block_hash: Optional[str] = None
    ):
        self.author_id: str = str(author_id)
        self.sequence: int = int(sequence)
        self.parent_hashes: List[str] = sorted(list(parent_hashes))
        self.vector_clock: Dict[str, int] = dict(vector_clock)
        self.operation: Dict[str, Any] = copy_clean_dict(operation)
        self.timestamp: float = float(time.time() if timestamp is None else timestamp)
        
        # Calculate payload digest
        op_canonical = json.dumps(self.operation, sort_keys=True, separators=(',', ':'))
        self.payload_digest: str = sha256_digest(op_canonical)

        # Calculate block hash if not provided
        computed_hash = self.compute_hash()
        if block_hash and block_hash != computed_hash:
            raise ValueError(f"Block hash mismatch: expected {block_hash}, computed {computed_hash}")
        self.block_hash: str = computed_hash

    def compute_hash(self) -> str:
        """Compute SHA-256 digest over canonical block fields."""
        payload = {
            "author_id": self.author_id,
            "sequence": self.sequence,
            "parent_hashes": self.parent_hashes,
            "vector_clock": dict(sorted(self.vector_clock.items())),
            "payload_digest": self.payload_digest,
            "timestamp": round(self.timestamp, 4)
        }
        canonical_str = json.dumps(payload, sort_keys=True, separators=(',', ':'))
        return sha256_digest(canonical_str)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "block_hash": self.block_hash,
            "author_id": self.author_id,
            "sequence": self.sequence,
            "parent_hashes": self.parent_hashes,
            "vector_clock": self.vector_clock,
            "operation": self.operation,
            "payload_digest": self.payload_digest,
            "timestamp": self.timestamp
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> MerkleDAGNode:
        return cls(
            author_id=data["author_id"],
            sequence=data["sequence"],
            parent_hashes=data.get("parent_hashes", []),
            vector_clock=data.get("vector_clock", {}),
            operation=data.get("operation", {}),
            timestamp=data.get("timestamp"),
            block_hash=data.get("block_hash")
        )

    def __repr__(self) -> str:
        return f"MerkleDAGNode(hash={self.block_hash[:8]}..., author={self.author_id}, seq={self.sequence})"


def copy_clean_dict(d: Dict[str, Any]) -> Dict[str, Any]:
    """Helper to ensure JSON-serializable copy."""
    return json.loads(json.dumps(d, default=str))


class MerkleDAGTree:
    """
    Append-only Merkle-DAG Causal Tree storing execution blocks.
    Tracks causal parents, tips (heads), and builds Merkle roots for verification.
    """

    GENESIS_HASH = "0" * 64

    def __init__(self):
        self._nodes: Dict[str, MerkleDAGNode] = {}
        self._children: Dict[str, Set[str]] = {}
        self._heads: Set[str] = set()

    def add_node(self, node: MerkleDAGNode) -> str:
        """Add a validated block to the DAG."""
        if node.block_hash in self._nodes:
            return node.block_hash

        # Verify parent existence if not genesis
        for p in node.parent_hashes:
            if p != self.GENESIS_HASH and p not in self._nodes:
                raise ValueError(f"Parent block {p} not found in MerkleDAG")

        self._nodes[node.block_hash] = node
        
        # Track child relationships
        for p in node.parent_hashes:
            if p not in self._children:
                self._children[p] = set()
            self._children[p].add(node.block_hash)
            # Parent is no longer a head
            self._heads.discard(p)

        # New node is currently a head
        self._heads.add(node.block_hash)
        return node.block_hash

    def get_node(self, block_hash: str) -> Optional[MerkleDAGNode]:
        return self._nodes.get(block_hash)

    def get_heads(self) -> List[str]:
        """Return the current tip hashes (unreferenced leaves)."""
        if not self._heads and not self._nodes:
            return [self.GENESIS_HASH]
        return sorted(list(self._heads))

    def compute_merkle_root(self) -> str:
        """
        Compute a single cryptographic 32-byte Merkle root over all current heads/tips.
        Uses pairwise SHA-256 tree reduction.
        """
        leaves = self.get_heads()
        if not leaves:
            return sha256_digest("EMPTY_DAG")
        if len(leaves) == 1:
            return leaves[0]

        current_layer = sorted(leaves)
        while len(current_layer) > 1:
            next_layer = []
            for i in range(0, len(current_layer), 2):
                left = current_layer[i]
                right = current_layer[i + 1] if i + 1 < len(current_layer) else left
                combined = sha256_digest(left + right)
                next_layer.append(combined)
            current_layer = next_layer
        return current_layer[0]

    def topological_sort(self) -> List[MerkleDAGNode]:
        """
        Return all nodes in causal topological order (parents before children).
        """
        visited: Set[str] = set()
        order: List[MerkleDAGNode] = []

        def visit(node_hash: str):
            if node_hash in visited or node_hash == self.GENESIS_HASH:
                return
            node = self._nodes.get(node_hash)
            if not node:
                return
            for parent_hash in node.parent_hashes:
                visit(parent_hash)
            visited.add(node_hash)
            order.append(node)

        for head in sorted(self._heads):
            visit(head)

        return order

    def find_unshared_nodes(self, known_hashes: Set[str]) -> List[MerkleDAGNode]:
        """
        Find all nodes in this DAG that are not present in known_hashes.
        Returns nodes in causal topological order.
        """
        topo = self.topological_sort()
        return [node for node in topo if node.block_hash not in known_hashes]

    def find_lowest_common_ancestor(self, hash_a: str, hash_b: str) -> Optional[str]:
        """
        Find the lowest common ancestor (LCA) between two block hashes.
        """
        if hash_a == hash_b:
            return hash_a

        def get_ancestors(start_hash: str) -> Set[str]:
            ancestors = set()
            queue = [start_hash]
            while queue:
                curr = queue.pop(0)
                if curr in ancestors or curr == self.GENESIS_HASH:
                    continue
                ancestors.add(curr)
                node = self._nodes.get(curr)
                if node:
                    queue.extend(node.parent_hashes)
            return ancestors

        ancestors_a = get_ancestors(hash_a)
        ancestors_b = get_ancestors(hash_b)
        common = ancestors_a & ancestors_b
        if not common:
            return None

        # Pick the common ancestor with the maximum depth / topological position
        topo_hashes = [n.block_hash for n in self.topological_sort()]
        topo_index = {h: i for i, h in enumerate(topo_hashes)}
        return max(common, key=lambda h: topo_index.get(h, -1))

    def __len__(self) -> int:
        return len(self._nodes)
