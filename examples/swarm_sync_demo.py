"""
Interactive demonstration of agent-crdt-sync across a 4-agent swarm.
"""

from agent_crdt_sync.mesh import PeerNode, InMemoryTransport, SyncEngine


def main():
    print("=== Agent CRDT Sync: Swarm Demo ===")
    transport = InMemoryTransport()

    # Spin up 4 autonomous agents
    agents = [
        PeerNode("agent-researcher"),
        PeerNode("agent-coder"),
        PeerNode("agent-qa"),
        PeerNode("agent-deployer")
    ]
    for a in agents:
        transport.register_node(a)

    print("[1] Performing concurrent decentralized operations...")
    agents[0].set_register("mission_goal", "Deploy v1.0 autonomous microservice")
    agents[0].add_set_element("completed_tasks", "Literature review & architecture")

    agents[1].add_set_element("completed_tasks", "Core algorithmic CRDT engine")
    agents[1].increment_counter("tests_written", 30)

    agents[2].add_set_element("completed_tasks", "Fuzzing & boundary verification")
    agents[2].increment_counter("tests_written", 21)

    agents[3].set_register("deployment_target", "us-east-cluster")
    agents[3].increment_counter("deploy_cycles", 1)

    print("[2] Synchronizing swarm across P2P anti-entropy gossip mesh...")
    sync_engine = SyncEngine(transport)
    applied = sync_engine.sync_all_pairs()
    print(f"    Total deltas propagated: {applied}")

    print("[3] Verifying Swarm Consistency & Convergence:")
    is_converged = sync_engine.is_converged()
    print(f"    Swarm Converged: {is_converged}")

    merkle_root = agents[0].get_merkle_root()
    state_hash = agents[0].get_state_commitment()
    print(f"    Cryptographic Merkle Root: {merkle_root}")
    print(f"    State Commitment Digest:   {state_hash}")

    sample_doc = agents[0].doc.snapshot()
    print("\n[4] Converged Swarm Document State:")
    print(f"    Registers: {sample_doc['registers']}")
    print(f"    Completed Tasks Set: {sample_doc['sets']['completed_tasks']}")
    print(f"    Total Tests Counter: {sample_doc['counters']['tests_written']}")
    print(f"    Deploy Cycles:       {sample_doc['counters']['deploy_cycles']}")


if __name__ == "__main__":
    main()
