"""
Unit tests for Merkle-DAG Causal Vector Tree.
"""

import pytest
from agent_crdt_sync.merkle_dag import MerkleDAGNode, MerkleDAGTree, sha256_digest


def test_merkle_dag_node_creation():
    node = MerkleDAGNode(
        author_id="agent-alpha",
        sequence=1,
        parent_hashes=[MerkleDAGTree.GENESIS_HASH],
        vector_clock={"agent-alpha": 1},
        operation={"type": "set", "key": "k1", "val": "v1"},
        timestamp=100.0
    )
    assert len(node.block_hash) == 64
    assert node.compute_hash() == node.block_hash
    assert node.author_id == "agent-alpha"
    assert node.sequence == 1


def test_merkle_dag_node_tampering_detection():
    node = MerkleDAGNode(
        author_id="agent-alpha",
        sequence=1,
        parent_hashes=[MerkleDAGTree.GENESIS_HASH],
        vector_clock={"agent-alpha": 1},
        operation={"type": "set", "key": "k1", "val": "v1"},
        timestamp=100.0
    )
    data = node.to_dict()
    # Tamper with author_id without changing block_hash
    data["author_id"] = "malicious-agent"
    with pytest.raises(ValueError):
        MerkleDAGNode.from_dict(data)


def test_merkle_dag_tree_basic_add_and_heads():
    dag = MerkleDAGTree()
    assert dag.get_heads() == [MerkleDAGTree.GENESIS_HASH]

    n1 = MerkleDAGNode(
        author_id="a1",
        sequence=1,
        parent_hashes=[MerkleDAGTree.GENESIS_HASH],
        vector_clock={"a1": 1},
        operation={"op": 1},
        timestamp=1.0
    )
    dag.add_node(n1)
    assert dag.get_heads() == [n1.block_hash]

    n2 = MerkleDAGNode(
        author_id="a1",
        sequence=2,
        parent_hashes=[n1.block_hash],
        vector_clock={"a1": 2},
        operation={"op": 2},
        timestamp=2.0
    )
    dag.add_node(n2)
    # n1 is no longer a head; n2 is the new head
    assert dag.get_heads() == [n2.block_hash]


def test_merkle_dag_tree_fork_and_merge():
    dag = MerkleDAGTree()
    root = MerkleDAGNode(
        author_id="coord",
        sequence=1,
        parent_hashes=[MerkleDAGTree.GENESIS_HASH],
        vector_clock={"coord": 1},
        operation={"init": True},
        timestamp=1.0
    )
    dag.add_node(root)

    # Branch A
    branch_a = MerkleDAGNode(
        author_id="worker-a",
        sequence=1,
        parent_hashes=[root.block_hash],
        vector_clock={"coord": 1, "worker-a": 1},
        operation={"branch": "A"},
        timestamp=2.0
    )
    dag.add_node(branch_a)

    # Branch B
    branch_b = MerkleDAGNode(
        author_id="worker-b",
        sequence=1,
        parent_hashes=[root.block_hash],
        vector_clock={"coord": 1, "worker-b": 1},
        operation={"branch": "B"},
        timestamp=2.0
    )
    dag.add_node(branch_b)

    heads = dag.get_heads()
    assert len(heads) == 2
    assert branch_a.block_hash in heads
    assert branch_b.block_hash in heads

    # Merge node referencing both branches
    merge_node = MerkleDAGNode(
        author_id="coord",
        sequence=2,
        parent_hashes=[branch_a.block_hash, branch_b.block_hash],
        vector_clock={"coord": 2, "worker-a": 1, "worker-b": 1},
        operation={"merge": True},
        timestamp=3.0
    )
    dag.add_node(merge_node)
    assert dag.get_heads() == [merge_node.block_hash]


def test_merkle_dag_topological_sort():
    dag = MerkleDAGTree()
    n1 = MerkleDAGNode("a1", 1, [MerkleDAGTree.GENESIS_HASH], {"a1": 1}, {"n": 1}, 1.0)
    n2 = MerkleDAGNode("a1", 2, [n1.block_hash], {"a1": 2}, {"n": 2}, 2.0)
    n3 = MerkleDAGNode("a1", 3, [n2.block_hash], {"a1": 3}, {"n": 3}, 3.0)

    dag.add_node(n1)
    dag.add_node(n2)
    dag.add_node(n3)

    sorted_nodes = dag.topological_sort()
    assert [n.block_hash for n in sorted_nodes] == [n1.block_hash, n2.block_hash, n3.block_hash]


def test_merkle_dag_lowest_common_ancestor():
    dag = MerkleDAGTree()
    root = MerkleDAGNode("a", 1, [MerkleDAGTree.GENESIS_HASH], {"a": 1}, {"root": 1}, 1.0)
    dag.add_node(root)

    left = MerkleDAGNode("a", 2, [root.block_hash], {"a": 2}, {"left": 1}, 2.0)
    right = MerkleDAGNode("b", 1, [root.block_hash], {"a": 1, "b": 1}, {"right": 1}, 2.0)
    dag.add_node(left)
    dag.add_node(right)

    lca = dag.find_lowest_common_ancestor(left.block_hash, right.block_hash)
    assert lca == root.block_hash


def test_merkle_root_computation():
    dag = MerkleDAGTree()
    n1 = MerkleDAGNode("a", 1, [MerkleDAGTree.GENESIS_HASH], {"a": 1}, {"x": 1}, 1.0)
    dag.add_node(n1)
    # When single head, root is head's hash
    assert dag.compute_merkle_root() == n1.block_hash

    # With multiple heads, pairwise hash reduction is deterministic
    n2 = MerkleDAGNode("b", 1, [MerkleDAGTree.GENESIS_HASH], {"b": 1}, {"x": 2}, 1.0)
    dag.add_node(n2)
    heads = sorted([n1.block_hash, n2.block_hash])
    expected_root = sha256_digest(heads[0] + heads[1])
    assert dag.compute_merkle_root() == expected_root
