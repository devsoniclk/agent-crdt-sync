"""
Multi-Agent Peer-to-Peer State Propagation & Anti-Entropy Gossip Mesh Network.
"""

from __future__ import annotations
import time
import copy
import random
from typing import Dict, List, Set, Optional, Tuple, Any
from .vector_clock import VectorClock
from .crdt import CRDTDocument
from .merkle_dag import MerkleDAGTree, MerkleDAGNode
from .codec import BinarySerializer, DeltaCompactor, MSG_DELTA_SYNC, MSG_HEARTBEAT
from .security import ByzantineFilter, MerkleStateVerifier


class PeerNode:
    """
    An autonomous agent node in the CRDT swarm.
    Maintains local CRDT document, Merkle-DAG causal tree, and Vector Clock.
    """

    def __init__(self, node_id: str, doc_id: str = "shared_swarm_state"):
        self.node_id: str = str(node_id)
        self.doc_id: str = str(doc_id)
        self.clock: VectorClock = VectorClock({self.node_id: 0})
        self.doc: CRDTDocument = CRDTDocument(doc_id=self.doc_id, node_id=self.node_id)
        self.dag: MerkleDAGTree = MerkleDAGTree()
        self.byzantine_filter: ByzantineFilter = ByzantineFilter()
        self.sequence: int = 0

    def _commit_operation(self, op: Dict[str, Any]) -> MerkleDAGNode:
        """Internal helper to seal and commit an operation to the local DAG and Clock."""
        self.sequence += 1
        self.clock.increment(self.node_id, 1)

        parent_hashes = self.dag.get_heads()
        node = MerkleDAGNode(
            author_id=self.node_id,
            sequence=self.sequence,
            parent_hashes=parent_hashes,
            vector_clock=self.clock.as_dict(),
            operation=op,
            timestamp=time.time()
        )
        self.dag.add_node(node)
        self.byzantine_filter.record_verified_node(node)
        return node

    def set_register(self, key: str, value: Any) -> MerkleDAGNode:
        """Set a value in an LWWRegister."""
        now = time.time()
        self.doc.set_register(key, value, timestamp=now, node_id=self.node_id)
        op = {
            "type": "set_register",
            "target": key,
            "value": value,
            "timestamp": now,
            "node_id": self.node_id
        }
        return self._commit_operation(op)

    def add_set_element(self, key: str, element: Any) -> Tuple[str, MerkleDAGNode]:
        """Add an element to an OR-Set."""
        tag = self.doc.get_set(key).add(element)
        op = {
            "type": "add_set",
            "target": key,
            "element": element,
            "tag": tag
        }
        node = self._commit_operation(op)
        return tag, node

    def remove_set_element(self, key: str, element: Any) -> Tuple[Set[str], MerkleDAGNode]:
        """Remove an element from an OR-Set."""
        removed_tags = self.doc.get_set(key).remove(element)
        op = {
            "type": "remove_set",
            "target": key,
            "element": element,
            "removed_tags": list(removed_tags)
        }
        node = self._commit_operation(op)
        return removed_tags, node

    def increment_counter(self, key: str, amount: int = 1) -> Tuple[int, MerkleDAGNode]:
        """Increment a distributed PN-Counter."""
        val = self.doc.get_counter(key).increment(amount, node_id=self.node_id)
        op = {
            "type": "increment_counter",
            "target": key,
            "amount": amount,
            "node_id": self.node_id
        }
        node = self._commit_operation(op)
        return val, node

    def decrement_counter(self, key: str, amount: int = 1) -> Tuple[int, MerkleDAGNode]:
        """Decrement a distributed PN-Counter."""
        val = self.doc.get_counter(key).decrement(amount, node_id=self.node_id)
        op = {
            "type": "decrement_counter",
            "target": key,
            "amount": amount,
            "node_id": self.node_id
        }
        node = self._commit_operation(op)
        return val, node

    def get_merkle_root(self) -> str:
        """Compute the current Merkle root over local DAG tips."""
        return self.dag.compute_merkle_root()

    def get_state_commitment(self) -> str:
        """Compute cryptographic state hash over the CRDT document."""
        return MerkleStateVerifier.compute_document_hash(self.doc)

    def generate_delta_packet(self, remote_clock: VectorClock, binary: bool = True) -> bytes | Dict[str, Any]:
        """
        Generate a delta sync packet containing only unobserved DAG nodes
        for a peer with the given vector clock.
        """
        all_nodes = self.dag.topological_sort()
        delta_nodes = DeltaCompactor.compute_delta(all_nodes, remote_clock)

        payload = {
            "sender_id": self.node_id,
            "clock": self.clock.as_dict(),
            "merkle_root": self.get_merkle_root(),
            "deltas": delta_nodes
        }

        if binary:
            return BinarySerializer.pack(MSG_DELTA_SYNC, payload, compress=True)
        return payload

    def apply_remote_delta(self, packet: bytes | Dict[str, Any]) -> Tuple[int, List[str]]:
        """
        Validate and apply an incoming delta sync packet.
        Returns (applied_count, rejected_reasons).
        """
        if isinstance(packet, (bytes, bytearray)):
            _, payload = BinarySerializer.unpack(packet)
        else:
            payload = packet

        sender_id = payload.get("sender_id")
        remote_clock_dict = payload.get("clock", {})
        remote_clock = VectorClock(remote_clock_dict)
        raw_deltas = payload.get("deltas", [])

        applied = 0
        rejections: List[str] = []
        now = time.time()

        for delta_dict in raw_deltas:
            try:
                node = MerkleDAGNode.from_dict(delta_dict)
            except Exception as e:
                rejections.append(f"Deserialization error: {e}")
                continue

            # Validate through Byzantine filter
            is_valid, reason = self.byzantine_filter.validate_incoming_node(node, current_wall_time=now)
            if not is_valid:
                rejections.append(f"Rejected node {node.block_hash[:8]}...: {reason}")
                continue

            # Add to DAG if not already present
            if node.block_hash not in self.dag._nodes:
                try:
                    self.dag.add_node(node)
                except ValueError as e:
                    # Missing parent dependencies can happen if out of order
                    rejections.append(f"DAG insertion error for {node.block_hash[:8]}...: {e}")
                    continue

                # Apply operation to local CRDT document
                self._apply_op_to_document(node.operation)
                self.byzantine_filter.record_verified_node(node)
                applied += 1

        # Merge vector clock with remote clock
        self.clock = self.clock.merge(remote_clock)
        return applied, rejections

    def _apply_op_to_document(self, op: Dict[str, Any]) -> None:
        """Apply an operation dictionary to the local CRDT document."""
        op_type = op.get("type")
        target = op.get("target")

        if op_type == "set_register" and target:
            self.doc.set_register(
                target,
                op.get("value"),
                timestamp=op.get("timestamp"),
                node_id=op.get("node_id")
            )
        elif op_type == "add_set" and target:
            elem = op.get("element")
            tag = op.get("tag")
            self.doc.get_set(target).add(elem, tag=tag)
        elif op_type == "remove_set" and target:
            elem = op.get("element")
            # Remove observed tags or element
            self.doc.get_set(target).remove(elem)
        elif op_type == "increment_counter" and target:
            amount = op.get("amount", 1)
            node_id = op.get("node_id", "")
            self.doc.get_counter(target).increment(amount, node_id=node_id)
        elif op_type == "decrement_counter" and target:
            amount = op.get("amount", 1)
            node_id = op.get("node_id", "")
            self.doc.get_counter(target).decrement(amount, node_id=node_id)


class InMemoryTransport:
    """
    Simulated P2P network transport for swarm testing.
    Supports network partitions, packet loss, and latency simulation.
    """

    def __init__(self):
        self.nodes: Dict[str, PeerNode] = {}
        self.partitions: List[Set[str]] = []
        self.packet_loss_rate: float = 0.0

    def register_node(self, node: PeerNode) -> None:
        self.nodes[node.node_id] = node

    def set_partitions(self, partitions: List[Set[str]]) -> None:
        """Partition nodes into isolated subgraphs."""
        self.partitions = partitions

    def clear_partitions(self) -> None:
        """Heal all network partitions."""
        self.partitions = []

    def can_communicate(self, src: str, dst: str) -> bool:
        """Check if two nodes can communicate across current partitions."""
        if not self.partitions:
            return True
        for part in self.partitions:
            if src in part and dst in part:
                return True
        return False

    def send(self, src: str, dst: str, packet: bytes | Dict[str, Any]) -> bool:
        """Send a packet from src to dst."""
        if not self.can_communicate(src, dst):
            return False
        if self.packet_loss_rate > 0.0 and random.random() < self.packet_loss_rate:
            return False
        dest_node = self.nodes.get(dst)
        if not dest_node:
            return False
        dest_node.apply_remote_delta(packet)
        return True

    def sync_pair(self, node_a_id: str, node_b_id: str) -> Tuple[int, int]:
        """Bi-directional sync between two peer nodes."""
        node_a = self.nodes.get(node_a_id)
        node_b = self.nodes.get(node_b_id)
        if not node_a or not node_b:
            return 0, 0
        if not self.can_communicate(node_a_id, node_b_id):
            return 0, 0

        # A -> B
        pkt_a = node_a.generate_delta_packet(node_b.clock, binary=True)
        applied_b, _ = node_b.apply_remote_delta(pkt_a)

        # B -> A
        pkt_b = node_b.generate_delta_packet(node_a.clock, binary=True)
        applied_a, _ = node_a.apply_remote_delta(pkt_b)

        return applied_a, applied_b


class SyncEngine:
    """
    Orchestrates swarm anti-entropy gossip cycles and checks state convergence.
    """

    def __init__(self, transport: InMemoryTransport):
        self.transport = transport

    def run_gossip_round(self) -> int:
        """Run one round of pairwise gossip across all registered peer nodes."""
        node_ids = list(self.transport.nodes.keys())
        if len(node_ids) < 2:
            return 0

        total_applied = 0
        random.shuffle(node_ids)
        for i in range(len(node_ids)):
            src = node_ids[i]
            # Pick a random neighbor
            dst = random.choice([n for n in node_ids if n != src])
            app_a, app_b = self.transport.sync_pair(src, dst)
            total_applied += (app_a + app_b)
        return total_applied

    def sync_all_pairs(self) -> int:
        """Fully sync every pair of reachable nodes until quiet."""
        node_ids = list(self.transport.nodes.keys())
        total_applied = 0
        for _ in range(5):  # Max iterations for full transitive propagation
            round_applied = 0
            for i in range(len(node_ids)):
                for j in range(i + 1, len(node_ids)):
                    app_a, app_b = self.transport.sync_pair(node_ids[i], node_ids[j])
                    round_applied += (app_a + app_b)
            total_applied += round_applied
            if round_applied == 0:
                break
        return total_applied

    def is_converged(self) -> bool:
        """
        Verify that all registered nodes have identical Merkle roots and state commitments.
        """
        nodes = list(self.transport.nodes.values())
        if not nodes:
            return True
        first_merkle = nodes[0].get_merkle_root()
        first_state = nodes[0].get_state_commitment()

        for node in nodes[1:]:
            if node.get_merkle_root() != first_merkle:
                return False
            if node.get_state_commitment() != first_state:
                return False
        return True
