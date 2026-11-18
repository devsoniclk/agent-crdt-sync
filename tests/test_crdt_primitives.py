"""
Unit tests for CRDT primitives: LWWRegister, LWWElementSet, ORSet, PNCounter, and CRDTDocument.
"""

import pytest
from agent_crdt_sync.crdt import (
    LWWRegister,
    LWWElementSet,
    ORSet,
    PNCounter,
    CRDTDocument
)


def test_lww_register_basic():
    reg = LWWRegister("initial", timestamp=100.0, node_id="agent-1")
    assert reg.value == "initial"
    
    # Earlier timestamp does not overwrite
    reg.set("older", timestamp=90.0, node_id="agent-2")
    assert reg.value == "initial"

    # Later timestamp overwrites
    reg.set("newer", timestamp=110.0, node_id="agent-2")
    assert reg.value == "newer"


def test_lww_register_tiebreaker():
    # Same timestamp: higher node_id wins
    reg1 = LWWRegister("val-a", timestamp=100.0, node_id="node-a")
    reg2 = LWWRegister("val-b", timestamp=100.0, node_id="node-b")
    
    merged = reg1.merge(reg2)
    assert merged.value == "val-b"
    assert merged.node_id == "node-b"


def test_lww_register_serialization():
    reg = LWWRegister("state-1", timestamp=100.5, node_id="node-x")
    d = reg.as_dict()
    restored = LWWRegister.from_dict(d)
    assert restored.value == reg.value
    assert restored.timestamp == reg.timestamp
    assert restored.node_id == reg.node_id


def test_lww_element_set():
    s = LWWElementSet(bias="add")
    s.add("item-1", timestamp=10.0)
    assert "item-1" in s
    assert s.contains("item-1")

    # Remove with later timestamp
    s.remove("item-1", timestamp=20.0)
    assert "item-1" not in s

    # Re-add with even later timestamp
    s.add("item-1", timestamp=30.0)
    assert "item-1" in s


def test_lww_element_set_bias():
    # Same timestamp tie: add bias wins
    s_add = LWWElementSet(bias="add")
    s_add.add("item", timestamp=10.0)
    s_add.remove("item", timestamp=10.0)
    assert "item" in s_add

    # Same timestamp tie: remove bias wins
    s_rem = LWWElementSet(bias="remove")
    s_rem.add("item", timestamp=10.0)
    s_rem.remove("item", timestamp=10.0)
    assert "item" not in s_rem


def test_lww_element_set_merge():
    s1 = LWWElementSet()
    s1.add("a", timestamp=10.0)
    s1.add("b", timestamp=10.0)

    s2 = LWWElementSet()
    s2.remove("a", timestamp=20.0)
    s2.add("c", timestamp=15.0)

    merged = s1.merge(s2)
    elems = set(merged.elements())
    assert "a" not in elems
    assert "b" in elems
    assert "c" in elems


def test_orset_add_remove():
    orset = ORSet[str]()
    tag1 = orset.add("apple")
    assert "apple" in orset
    assert orset.contains("apple")

    # Add same element with another tag
    tag2 = orset.add("apple")
    assert len(orset.elements()) == 1

    # Remove observed tags
    removed = orset.remove("apple")
    assert tag1 in removed and tag2 in removed
    assert "apple" not in orset
    assert len(orset) == 0


def test_orset_concurrent_add_remove_convergence():
    # Agent 1 has 'apple'
    node1_set = ORSet[str]()
    tag1 = node1_set.add("apple")

    # Agent 2 starts with same tag1
    node2_set = ORSet[str]()
    node2_set.add("apple", tag=tag1)

    # Agent 1 removes 'apple' (removes tag1)
    node1_set.remove("apple")

    # Agent 2 concurrently re-adds 'apple' (creates tag2)
    tag2 = node2_set.add("apple")

    # Merge: tag2 survives because agent 1 only observed and removed tag1!
    merged = node1_set.merge(node2_set)
    assert "apple" in merged


def test_pn_counter():
    ctr = PNCounter(node_id="agent-1")
    assert ctr.value == 0
    ctr.increment(5)
    assert ctr.value == 5
    ctr.decrement(2)
    assert ctr.value == 3

    with pytest.raises(ValueError):
        ctr.increment(0)
    with pytest.raises(ValueError):
        ctr.decrement(-1)


def test_pn_counter_distributed_merge():
    ctr1 = PNCounter(node_id="a1")
    ctr2 = PNCounter(node_id="a2")

    ctr1.increment(10)
    ctr1.decrement(2)

    ctr2.increment(5)
    ctr2.decrement(1)

    # Val 1 = 8, Val 2 = 4
    merged = ctr1.merge(ctr2)
    # Total inc = 10 + 5 = 15; total dec = 2 + 1 = 3; value = 12
    assert merged.value == 12


def test_crdt_document():
    doc1 = CRDTDocument(doc_id="swarm_doc", node_id="agent-1")
    doc1.set_register("status", "running", timestamp=10.0)
    doc1.get_set("tasks").add("task-A")
    doc1.get_counter("ops").increment(5)

    doc2 = CRDTDocument(doc_id="swarm_doc", node_id="agent-2")
    doc2.set_register("status", "completed", timestamp=20.0)
    doc2.get_set("tasks").add("task-B")
    doc2.get_counter("ops").increment(3)

    merged = doc1.merge(doc2)
    snap = merged.snapshot()

    assert snap["registers"]["status"]["value"] == "completed"
    assert "task-A" in snap["sets"]["tasks"]
    assert "task-B" in snap["sets"]["tasks"]
    assert snap["counters"]["ops"] == 8
