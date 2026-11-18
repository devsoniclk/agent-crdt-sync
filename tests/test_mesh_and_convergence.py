"""
Integration tests for multi-agent P2P mesh network, gossip sync, and convergence.
"""

import pytest
from agent_crdt_sync.mesh import PeerNode, InMemoryTransport, SyncEngine


def test_peer_node_operations():
    node = PeerNode("agent-1")
    node.set_register("mode", "active")
    tag, _ = node.add_set_element("tasks", "task-1")
    val, _ = node.increment_counter("ticks", 1)

    assert node.doc.get_register("mode") == "active"
    assert "task-1" in node.doc.get_set("tasks")
    assert val == 1
    assert len(node.dag) == 3


def test_pair_sync_convergence():
    transport = InMemoryTransport()
    node_a = PeerNode("node-a")
    node_b = PeerNode("node-b")
    transport.register_node(node_a)
    transport.register_node(node_b)

    # Node A writes
    node_a.set_register("shared_topic", "consensus")
    node_a.add_set_element("peers", "node-a")

    # Node B writes
    node_b.add_set_element("peers", "node-b")
    node_b.increment_counter("votes", 3)

    # Sync A and B
    transport.sync_pair("node-a", "node-b")

    sync_engine = SyncEngine(transport)
    assert sync_engine.is_converged()
    assert node_a.get_merkle_root() == node_b.get_merkle_root()
    assert node_a.get_state_commitment() == node_b.get_state_commitment()

    # Verify merged contents
    assert node_b.doc.get_register("shared_topic") == "consensus"
    assert "node-a" in node_b.doc.get_set("peers")
    assert "node-b" in node_a.doc.get_set("peers")
    assert node_a.doc.get_counter("votes").value == 3


def test_swarm_gossip_convergence():
    transport = InMemoryTransport()
    agents = [PeerNode(f"agent-{i}") for i in range(5)]
    for a in agents:
        transport.register_node(a)

    # Every agent writes concurrently
    for i, a in enumerate(agents):
        a.set_register("last_actor", f"agent-{i}")
        a.add_set_element("registry", f"service-{i}")
        a.increment_counter("global_credits", 10)

    sync_engine = SyncEngine(transport)
    # Run gossip until converged
    sync_engine.sync_all_pairs()

    assert sync_engine.is_converged()
    root = agents[0].get_merkle_root()
    state_hash = agents[0].get_state_commitment()

    for a in agents[1:]:
        assert a.get_merkle_root() == root
        assert a.get_state_commitment() == state_hash
        assert a.doc.get_counter("global_credits").value == 50
        assert len(a.doc.get_set("registry").elements()) == 5


def test_network_partition_and_healing():
    transport = InMemoryTransport()
    node1 = PeerNode("node-1")
    node2 = PeerNode("node-2")
    node3 = PeerNode("node-3")
    node4 = PeerNode("node-4")

    for n in [node1, node2, node3, node4]:
        transport.register_node(n)

    # Partition into {1, 2} and {3, 4}
    transport.set_partitions([{ "node-1", "node-2" }, { "node-3", "node-4" }])

    # Isolated concurrent writes in partition 1
    node1.set_register("config_param", "cluster_1_value")
    node2.add_set_element("nodes_seen", "node-2")

    # Isolated concurrent writes in partition 2
    node3.set_register("config_param", "cluster_2_value")
    node4.add_set_element("nodes_seen", "node-4")

    # Sync within partitions
    transport.sync_pair("node-1", "node-2")
    transport.sync_pair("node-3", "node-4")

    # Should not be globally converged yet
    sync_engine = SyncEngine(transport)
    assert not sync_engine.is_converged()

    # Heal network partition
    transport.clear_partitions()

    # Run full sync
    sync_engine.sync_all_pairs()

    # Must be 100% converged
    assert sync_engine.is_converged()
    assert node1.get_state_commitment() == node3.get_state_commitment()
    assert "node-2" in node3.doc.get_set("nodes_seen")
    assert "node-4" in node1.doc.get_set("nodes_seen")


def test_byzantine_delta_rejection():
    transport = InMemoryTransport()
    honest_node = PeerNode("honest-1")
    transport.register_node(honest_node)

    # Generate forged delta packet
    forged_delta = {
        "block_hash": "f" * 64,
        "author_id": "malicious",
        "sequence": 1,
        "parent_hashes": [honest_node.dag.GENESIS_HASH],
        "vector_clock": {"malicious": 1},
        "operation": {"type": "set_register", "target": "hack", "value": "pwned"},
        "payload_digest": "bad_digest",
        "timestamp": 100.0
    }
    packet = {
        "sender_id": "malicious",
        "clock": {"malicious": 1},
        "deltas": [forged_delta]
    }

    applied, rejections = honest_node.apply_remote_delta(packet)
    assert applied == 0
    assert len(rejections) > 0
    # Honest node state remains untouched
    assert honest_node.doc.get_register("hack") is None
