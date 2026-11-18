"""
Command Line Interface (CLI) for agent-crdt-sync.
"""

from __future__ import annotations
import argparse
import sys
import time
import json
from .vector_clock import VectorClock
from .crdt import CRDTDocument, LWWRegister, ORSet, PNCounter
from .merkle_dag import MerkleDAGTree, MerkleDAGNode
from .mesh import PeerNode, InMemoryTransport, SyncEngine
from .security import MerkleStateVerifier


def cmd_info(args: argparse.Namespace) -> int:
    """Print system info and supported CRDT types."""
    info = {
        "engine": "agent-crdt-sync",
        "version": "0.1.0",
        "protocol_version": 1,
        "author": "Lakshitha Dananjaya (devsoniclk)",
        "supported_crdts": [
            "LWWRegister (Last-Write-Wins Register)",
            "LWWElementSet (LWW Element Set with configurable bias)",
            "ORSet (Observed-Remove Set without Tombstones)",
            "PNCounter (Positive-Negative Distributed Counter)",
            "CRDTDocument (Composite Multi-Type Swarm State Container)"
        ],
        "causal_structures": [
            "VectorClock (Lamport & Causal Ticks)",
            "MerkleDAGTree (Cryptographic Causal Execution DAG)"
        ],
        "security_features": [
            "Merkle Root Pairwise Verification",
            "Byzantine Monotonicity & Timestamp Drift Guard",
            "Zero-Copy CRC32 Binary Framing"
        ]
    }
    print(json.dumps(info, indent=2))
    return 0


def cmd_simulate(args: argparse.Namespace) -> int:
    """Simulate multi-agent swarm state convergence."""
    agents_count = args.agents
    ops_per_agent = args.ops
    use_partitions = args.partition

    print(f"=== Simulating Swarm Convergence ({agents_count} agents, {ops_per_agent} ops/agent) ===")
    transport = InMemoryTransport()
    nodes = []

    for i in range(agents_count):
        node = PeerNode(node_id=f"agent-{i+1}")
        nodes.append(node)
        transport.register_node(node)

    # Optional partition setup
    if use_partitions and agents_count >= 2:
        mid = agents_count // 2
        p1 = {n.node_id for n in nodes[:mid]}
        p2 = {n.node_id for n in nodes[mid:]}
        print(f"[!] Simulating network partition: {p1} <X> {p2}")
        transport.set_partitions([p1, p2])

    start_time = time.time()

    # Perform concurrent operations
    for idx, node in enumerate(nodes):
        for op_idx in range(ops_per_agent):
            # 1. Update register
            node.set_register(f"task_status", f"agent-{idx+1}-step-{op_idx}")
            # 2. Add set element
            node.add_set_element("completed_tasks", f"task-{idx+1}-{op_idx}")
            # 3. Increment counter
            node.increment_counter("total_computations", 1)

    elapsed_ops = time.time() - start_time
    total_ops = agents_count * ops_per_agent * 3
    print(f"[*] Performed {total_ops} concurrent operations in {elapsed_ops*1000:.2f}ms ({total_ops/elapsed_ops:.1f} ops/sec)")

    sync_engine = SyncEngine(transport)

    if use_partitions:
        print("[*] Reconnecting network partition...")
        transport.clear_partitions()

    print("[*] Propagating state deltas via P2P gossip mesh...")
    sync_start = time.time()
    applied = sync_engine.sync_all_pairs()
    sync_elapsed = time.time() - sync_start

    converged = sync_engine.is_converged()
    print(f"[*] Gossip sync finished: {applied} deltas applied in {sync_elapsed*1000:.2f}ms")
    print(f"[*] Convergence status: {'CONVERGED (100% Deterministic Consistency)' if converged else 'FAILED'}")

    root_hash = nodes[0].get_merkle_root()
    state_hash = nodes[0].get_state_commitment()
    print(f"[*] Swarm Merkle Root: {root_hash}")
    print(f"[*] Swarm State Hash:  {state_hash}")
    print(f"[*] Shared Counter:    {nodes[0].doc.get_counter('total_computations').value}")
    print(f"[*] Set Cardinality:   {len(nodes[0].doc.get_set('completed_tasks'))}")

    return 0 if converged else 1


def cmd_benchmark(args: argparse.Namespace) -> int:
    """Run high-throughput performance benchmark."""
    rounds = args.rounds
    print(f"=== Running Agent CRDT Sync Benchmark ({rounds} cycles) ===")

    transport = InMemoryTransport()
    node_a = PeerNode(node_id="benchmark-node-a")
    node_b = PeerNode(node_id="benchmark-node-b")
    transport.register_node(node_a)
    transport.register_node(node_b)

    t0 = time.time()
    for i in range(rounds):
        node_a.set_register("shared_key", f"val-a-{i}")
        node_b.set_register("shared_key", f"val-b-{i}")
        node_a.increment_counter("ctr", 2)
        node_b.decrement_counter("ctr", 1)

    t_ops = time.time() - t0
    total_ops = rounds * 4
    throughput = total_ops / t_ops if t_ops > 0 else 0

    t_sync_start = time.time()
    sync_engine = SyncEngine(transport)
    sync_engine.sync_all_pairs()
    t_sync = time.time() - t_sync_start

    converged = sync_engine.is_converged()

    # Measure binary compression ratio
    full_json = json.dumps(node_a.doc.snapshot()).encode('utf-8')
    packed_delta = node_a.generate_delta_packet(VectorClock(), binary=True)
    comp_ratio = len(full_json) / len(packed_delta) if len(packed_delta) > 0 else 1.0

    print(f"[*] Total Operations:       {total_ops}")
    print(f"[*] Execution Throughput:   {throughput:.1f} ops/sec")
    print(f"[*] Sync Time:              {t_sync*1000:.2f} ms")
    print(f"[*] Convergence Verified:   {converged}")
    print(f"[*] State Size (Raw JSON):  {len(full_json)} bytes")
    print(f"[*] Delta Size (Binary):    {len(packed_delta)} bytes")
    print(f"[*] Compression Ratio:      {comp_ratio:.2f}x")

    return 0 if converged else 1


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="agent-crdt-sync",
        description="Decentralized CRDT State Synchronization Engine for Autonomous AI Agent Swarms"
    )
    subparsers = parser.add_subparsers(dest="command", help="Command to execute")

    # info
    subparsers.add_parser("info", help="Display system and protocol capabilities")

    # simulate
    p_sim = subparsers.add_parser("simulate", help="Run multi-agent swarm state convergence simulation")
    p_sim.add_argument("--agents", type=int, default=5, help="Number of agent nodes in swarm")
    p_sim.add_argument("--ops", type=int, default=10, help="Number of operations per agent")
    p_sim.add_argument("--partition", action="store_true", help="Simulate split-brain network partition")

    # benchmark
    p_bm = subparsers.add_parser("benchmark", help="Run high-throughput performance benchmark")
    p_bm.add_argument("--rounds", type=int, default=500, help="Number of benchmark iterations")

    args = parser.parse_args()
    if not args.command:
        parser.print_help()
        sys.exit(0)

    if args.command == "info":
        sys.exit(cmd_info(args))
    elif args.command == "simulate":
        sys.exit(cmd_simulate(args))
    elif args.command == "benchmark":
        sys.exit(cmd_benchmark(args))
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
