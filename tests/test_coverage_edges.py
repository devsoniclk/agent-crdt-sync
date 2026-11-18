"""
Edge-case tests to achieve comprehensive test coverage across agent_crdt_sync.
"""

import sys
import pytest
from unittest.mock import patch
from agent_crdt_sync.vector_clock import VectorClock
from agent_crdt_sync.crdt import LWWRegister, LWWElementSet, ORSet, PNCounter, CRDTDocument
from agent_crdt_sync.merkle_dag import MerkleDAGNode, MerkleDAGTree
from agent_crdt_sync.codec import BinarySerializer, DeltaCompactor
from agent_crdt_sync.mesh import PeerNode, InMemoryTransport, SyncEngine
from agent_crdt_sync.security import ByzantineFilter, SecurityViolation
from agent_crdt_sync.cli import main


def test_vector_clock_extra_methods():
    vc = VectorClock({"a": 2, "b": 1})
    assert set(vc.nodes()) == {"a", "b"}
    assert "VectorClock" in repr(vc)

    # __ge__ and __gt__
    vc2 = VectorClock({"a": 1, "b": 1})
    assert vc >= vc2
    assert vc > vc2
    assert not (vc2 >= vc)
    assert not (vc2 > vc)

    # Comparison with non-VectorClock
    assert vc.__le__("invalid") == NotImplemented
    assert vc.__ge__("invalid") == NotImplemented
    assert not (vc == "invalid")


def test_crdt_primitives_extra():
    # LWWRegister repr
    reg = LWWRegister("test", 10.0, "node-1")
    assert "LWWRegister" in repr(reg)

    # LWWElementSet invalid bias
    with pytest.raises(ValueError):
        LWWElementSet(bias="invalid")

    # LWWElementSet dict and len
    s = LWWElementSet()
    s.add(123)
    assert len(s) == 1
    d = s.as_dict()
    assert d["bias"] == "add"

    # ORSet apply_delta and get_all_tags
    orset = ORSet()
    tag1 = orset.add("item-1")
    tags = orset.get_all_tags()
    assert "item-1" in repr(tags)
    d = orset.as_dict()
    assert "entries" in d

    # apply_delta
    orset.apply_delta(
        additions={"item-2": {"tag-x"}},
        removals={"item-1": {tag1}}
    )
    assert "item-1" not in orset
    assert "item-2" in orset

    # PNCounter repr and as_dict
    ctr = PNCounter("n1")
    ctr.increment(3)
    ctr.decrement(1)
    assert "PNCounter" in repr(ctr)
    d = ctr.as_dict()
    assert d["value"] == 2

    # CRDTDocument default getters
    doc = CRDTDocument("d1", "n1")
    assert doc.get_register("missing", "default_val") == "default_val"
    doc.set_register("r1", "v1")
    doc.get_set("s1").add("x")
    doc.get_counter("c1").increment(1)


def test_merkle_dag_extra():
    dag = MerkleDAGTree()
    assert len(dag) == 0

    # repr
    node = MerkleDAGNode("a1", 1, [dag.GENESIS_HASH], {"a1": 1}, {"op": "x"}, 10.0)
    assert "MerkleDAGNode" in repr(node)

    dag.add_node(node)
    assert len(dag) == 1

    # Adding same node again is a no-op
    assert dag.add_node(node) == node.block_hash

    # Missing parent error
    invalid_node = MerkleDAGNode("a1", 2, ["nonexistent" * 4 + "0000"], {"a1": 2}, {"op": "y"}, 20.0)
    with pytest.raises(ValueError, match="Parent block"):
        dag.add_node(invalid_node)

    # find_unshared_nodes
    unshared = dag.find_unshared_nodes(set())
    assert len(unshared) == 1
    assert dag.find_unshared_nodes({node.block_hash}) == []

    # LCA with self
    assert dag.find_lowest_common_ancestor(node.block_hash, node.block_hash) == node.block_hash


def test_mesh_decrement_and_remove():
    node = PeerNode("agent-test")
    # Decrement counter
    val, _ = node.decrement_counter("credits", 5)
    assert val == -5
    assert node.doc.get_counter("credits").value == -5

    # Add and remove set element
    node.add_set_element("tags", "v1.0")
    assert "v1.0" in node.doc.get_set("tags")
    removed_tags, _ = node.remove_set_element("tags", "v1.0")
    assert len(removed_tags) > 0
    assert "v1.0" not in node.doc.get_set("tags")


def test_sync_engine_gossip_rounds():
    transport = InMemoryTransport()
    n1 = PeerNode("n1")
    n2 = PeerNode("n2")
    n3 = PeerNode("n3")
    transport.register_node(n1)
    transport.register_node(n2)
    transport.register_node(n3)

    n1.set_register("reg", "val-1")
    n2.set_register("reg", "val-2")

    engine = SyncEngine(transport)
    total = engine.run_gossip_round()
    assert total >= 0


def test_byzantine_filter_invalid_sequence():
    bf = ByzantineFilter()
    # Sequence <= 0
    bad_node = MerkleDAGNode("bad", 0, [MerkleDAGTree.GENESIS_HASH], {"bad": 1}, {"op": 1}, 10.0)
    is_valid, reason = bf.validate_incoming_node(bad_node, 10.0)
    assert not is_valid
    assert "Invalid sequence" in reason


def test_cli_main_invocation():
    # test --help
    with patch.object(sys, "argv", ["agent-crdt-sync", "info"]):
        with pytest.raises(SystemExit) as exc:
            main()
        assert exc.value.code == 0
