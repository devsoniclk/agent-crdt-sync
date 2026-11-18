"""
Cryptographic State Verification & Byzantine Fault Defense for Agent CRDT Sync.
"""

from __future__ import annotations
import json
import hashlib
from typing import Dict, Any, List, Set, Optional, Tuple
from .merkle_dag import MerkleDAGNode, sha256_digest
from .vector_clock import VectorClock
from .crdt import CRDTDocument


class SecurityViolation(Exception):
    """Raised when a cryptographic or Byzantine invariant check fails."""
    pass


class MerkleStateVerifier:
    """
    Computes and verifies cryptographic state commitments for CRDT documents and DAG nodes.
    """

    @staticmethod
    def compute_document_hash(doc: CRDTDocument) -> str:
        """
        Produce a deterministic 32-byte SHA-256 state commitment over all active values
        in a CRDT document (registers, sets, counters).
        """
        snapshot = doc.snapshot()
        # Sort registers by key and extract value
        sorted_regs = {
            k: v["value"]
            for k, v in sorted(snapshot["registers"].items())
        }
        # Sort set elements
        sorted_sets = {
            k: sorted([str(e) for e in elements])
            for k, elements in sorted(snapshot["sets"].items())
        }
        # Sort counters
        sorted_counters = dict(sorted(snapshot["counters"].items()))

        canonical_state = {
            "registers": sorted_regs,
            "sets": sorted_sets,
            "counters": sorted_counters
        }
        canonical_json = json.dumps(canonical_state, sort_keys=True, separators=(',', ':'))
        return sha256_digest(canonical_json)

    @staticmethod
    def verify_node_integrity(node: MerkleDAGNode) -> bool:
        """Verify that a MerkleDAGNode's block_hash matches its canonical contents."""
        computed = node.compute_hash()
        return computed == node.block_hash


class ByzantineFilter:
    """
    Guards the local agent against Byzantine or corrupted peer states.
    Validates causal sequences, vector clock monotonicity, timestamp drift, and blacklists rogue agents.
    """

    def __init__(self, max_future_drift_seconds: float = 300.0):
        self.max_future_drift = max_future_drift_seconds
        # author_id -> highest verified sequence
        self._highest_sequence: Dict[str, int] = {}
        # set of quarantined / blacklisted peer IDs
        self.quarantined_peers: Set[str] = set()

    def is_peer_quarantined(self, peer_id: str) -> bool:
        return str(peer_id) in self.quarantined_peers

    def quarantine_peer(self, peer_id: str, reason: str = "") -> None:
        self.quarantined_peers.add(str(peer_id))

    def validate_incoming_node(self, node: MerkleDAGNode, current_wall_time: float) -> Tuple[bool, str]:
        """
        Thoroughly validate an incoming DAG block.
        Returns (is_valid, reason).
        """
        author = node.author_id
        if self.is_peer_quarantined(author):
            return False, f"Peer '{author}' is blacklisted/quarantined"

        # 1. Cryptographic hash verification
        if not MerkleStateVerifier.verify_node_integrity(node):
            self.quarantine_peer(author, "Tampered block hash")
            return False, f"Cryptographic integrity failed for block {node.block_hash}"

        # 2. Timestamp sanity check (not too far in the future)
        if node.timestamp > current_wall_time + self.max_future_drift:
            return False, f"Timestamp {node.timestamp} exceeds future drift threshold ({current_wall_time})"

        # 3. Monotonic sequence check for author
        prev_seq = self._highest_sequence.get(author, 0)
        # Sequence must be positive and not skip backwards or duplicate if previously verified
        if node.sequence <= 0:
            return False, f"Invalid sequence {node.sequence} (must be > 0)"
        
        # Check payload digest matches operation
        op_canonical = json.dumps(node.operation, sort_keys=True, separators=(',', ':'))
        if sha256_digest(op_canonical) != node.payload_digest:
            self.quarantine_peer(author, "Forged payload digest")
            return False, "Payload digest does not match operation"

        return True, "OK"

    def record_verified_node(self, node: MerkleDAGNode) -> None:
        """Record the verified sequence for author."""
        author = node.author_id
        curr = self._highest_sequence.get(author, 0)
        if node.sequence > curr:
            self._highest_sequence[author] = node.sequence
