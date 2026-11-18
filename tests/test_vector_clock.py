"""
Unit tests for VectorClock causal ordering and comparison.
"""

import pytest
from agent_crdt_sync.vector_clock import VectorClock


def test_vector_clock_init_and_get():
    vc = VectorClock({"agent-1": 2, "agent-2": 5})
    assert vc.get("agent-1") == 2
    assert vc.get("agent-2") == 5
    assert vc.get("unknown") == 0


def test_vector_clock_invalid_init():
    with pytest.raises(ValueError):
        VectorClock({"agent-1": -1})


def test_vector_clock_increment():
    vc = VectorClock()
    vc.increment("agent-1", 1)
    vc.increment("agent-1", 2)
    assert vc.get("agent-1") == 3

    with pytest.raises(ValueError):
        vc.increment("agent-1", 0)


def test_vector_clock_set():
    vc = VectorClock()
    vc.set("node-a", 10)
    assert vc.get("node-a") == 10

    with pytest.raises(ValueError):
        vc.set("node-a", -5)


def test_vector_clock_copy_and_dict():
    vc1 = VectorClock({"a": 1, "b": 2})
    vc2 = vc1.copy()
    assert vc1 == vc2
    vc2.increment("a", 1)
    assert vc1.get("a") == 1
    assert vc2.get("a") == 2
    assert vc1.as_dict() == {"a": 1, "b": 2}


def test_vector_clock_merge():
    vc1 = VectorClock({"a": 3, "b": 1})
    vc2 = VectorClock({"a": 1, "b": 4, "c": 2})
    merged = vc1.merge(vc2)
    assert merged.get("a") == 3
    assert merged.get("b") == 4
    assert merged.get("c") == 2


def test_vector_clock_comparisons():
    # Causal precedence: vc1 < vc2
    vc1 = VectorClock({"a": 1, "b": 1})
    vc2 = VectorClock({"a": 2, "b": 1})
    assert vc1 < vc2
    assert vc1 <= vc2
    assert not (vc2 < vc1)
    assert vc2 > vc1
    assert vc2 >= vc1
    assert vc1.causal_relation(vc2) == "BEFORE"
    assert vc2.causal_relation(vc1) == "AFTER"
    assert vc1.is_causally_prior(vc2)


def test_vector_clock_concurrent():
    vc1 = VectorClock({"a": 2, "b": 1})
    vc2 = VectorClock({"a": 1, "b": 2})
    assert not (vc1 <= vc2)
    assert not (vc2 <= vc1)
    assert vc1.is_concurrent(vc2)
    assert vc2.is_concurrent(vc1)
    assert vc1.causal_relation(vc2) == "CONCURRENT"


def test_vector_clock_equal():
    vc1 = VectorClock({"a": 1, "b": 2})
    vc2 = VectorClock({"a": 1, "b": 2})
    assert vc1 == vc2
    assert vc1.causal_relation(vc2) == "EQUAL"


def test_vector_clock_distance():
    vc1 = VectorClock({"a": 1, "b": 5})
    vc2 = VectorClock({"a": 4, "b": 2, "c": 3})
    # dist = |1-4| + |5-2| + |0-3| = 3 + 3 + 3 = 9
    assert vc1.distance(vc2) == 9
