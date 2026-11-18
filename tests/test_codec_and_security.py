"""
Unit tests for BinarySerializer, DeltaCompactor, MerkleStateVerifier, and ByzantineFilter.
"""

import time
import pytest
from agent_crdt_sync.codec import BinarySerializer, DeltaCompactor, MSG_DELTA_SYNC
from agent_crdt_sync.vector_clock import VectorClock
from agent_crdt_sync.merkle_dag import MerkleDAGNode, MerkleDAGTree
from agent_crdt_sync.crdt import CRDTDocument
from agent_crdt_sync.security import MerkleStateVerifier, ByzantineFilter


def test_binary_serializer_roundtrip():
    payload = {
        "status": "active",
        "values": [1, 2, 3, 4],
        "meta": {"agent": "forge", "tick": 42}
    }
    packed = BinarySerializer.pack(MSG_DELTA_SYNC, payload, compress=True)
    msg_type, unpacked = BinarySerializer.unpack(packed)
    assert msg_type == MSG_DELTA_SYNC
    assert unpacked == payload


def test_binary_serializer_crc_check():
    payload = {"data": "test_integrity"}
    packed = bytearray(BinarySerializer.pack(MSG_DELTA_SYNC, payload, compress=False))
    
    # Corrupt last byte
    packed[-1] ^= 0xFF
    with pytest.raises(ValueError, match="CRC32 mismatch"):
        BinarySerializer.unpack(bytes(packed))


def test_binary_serializer_invalid_header():
    invalid_data = b"BADD" + b"\x00" * 20
    with pytest.raises(ValueError, match="Invalid magic header"):
        BinarySerializer.unpack(invalid_data)


def test_delta_compactor_compute_delta():
    n1 = MerkleDAGNode("a1", 1, [MerkleDAGTree.GENESIS_HASH], {"a1": 1}, {"op": 1}, 1.0)
    n2 = MerkleDAGNode("a1", 2, [n1.block_hash], {"a1": 2}, {"op": 2}, 2.0)
    n3 = MerkleDAGNode("a2", 1, [n1.block_hash], {"a1": 1, "a2": 1}, {"op": 3}, 2.0)

    # Remote has only observed a1 up to sequence 1, and no a2
    remote_clock = VectorClock({"a1": 1, "a2": 0})
    deltas = DeltaCompactor.compute_delta([n1, n2, n3], remote_clock)

    delta_hashes = [d["block_hash"] for d in deltas]
    assert n1.block_hash not in delta_hashes
    assert n2.block_hash in delta_hashes
    assert n3.block_hash in delta_hashes


def test_delta_compactor_compact_operations():
    # Multiple register updates to the same target should be squashed
    node_d1 = {
        "sequence": 1,
        "timestamp": 10.0,
        "operation": {"type": "set_register", "target": "task", "value": "old", "timestamp": 10.0}
    }
    node_d2 = {
        "sequence": 2,
        "timestamp": 20.0,
        "operation": {"type": "set_register", "target": "task", "value": "new", "timestamp": 20.0}
    }
    compacted = DeltaCompactor.compact_operations([node_d1, node_d2])
    assert len(compacted) == 1
    assert compacted[0]["operation"]["value"] == "new"


def test_merkle_state_verifier_document_hash():
    doc1 = CRDTDocument("doc1", "node1")
    doc1.set_register("reg1", "value1", timestamp=10.0)
    doc1.get_set("set1").add("item1")
    doc1.get_counter("ctr1").increment(5)

    doc2 = CRDTDocument("doc1", "node2")
    doc2.set_register("reg1", "value1", timestamp=10.0)
    doc2.get_set("set1").add("item1")
    doc2.get_counter("ctr1").increment(5)

    # State hashes must be completely identical across identical document states
    h1 = MerkleStateVerifier.compute_document_hash(doc1)
    h2 = MerkleStateVerifier.compute_document_hash(doc2)
    assert h1 == h2


def test_byzantine_filter_valid_and_quarantine():
    bf = ByzantineFilter(max_future_drift_seconds=60.0)
    now = time.time()

    valid_node = MerkleDAGNode("agent-1", 1, [MerkleDAGTree.GENESIS_HASH], {"agent-1": 1}, {"op": "valid"}, now)
    is_valid, reason = bf.validate_incoming_node(valid_node, now)
    assert is_valid
    assert reason == "OK"
    bf.record_verified_node(valid_node)

    # Future drift check
    future_node = MerkleDAGNode("agent-2", 1, [MerkleDAGTree.GENESIS_HASH], {"agent-2": 1}, {"op": "future"}, now + 500.0)
    is_valid, reason = bf.validate_incoming_node(future_node, now)
    assert not is_valid
    assert "future drift threshold" in reason

    # Blacklist / quarantine check
    bf.quarantine_peer("rogue-agent", "Malicious activity")
    rogue_node = MerkleDAGNode("rogue-agent", 1, [MerkleDAGTree.GENESIS_HASH], {"rogue-agent": 1}, {"op": "bad"}, now)
    is_valid, reason = bf.validate_incoming_node(rogue_node, now)
    assert not is_valid
    assert "blacklisted/quarantined" in reason
