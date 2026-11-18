"""
Performance and convergence benchmark for agent-crdt-sync.
"""

import time
import json
from agent_crdt_sync.mesh import PeerNode, InMemoryTransport, SyncEngine
from agent_crdt_sync.vector_clock import VectorClock


def run_benchmark(num_agents: int = 10, ops_per_agent: int = 100):
    print(f"=== Running Agent CRDT Benchmark ({num_agents} agents, {ops_per_agent} ops/agent) ===")
    transport = InMemoryTransport()
    agents = [PeerNode(f"bench-agent-{i}") for i in range(num_agents)]
    for a in agents:
        transport.register_node(a)

    # 1. Measure Operation Throughput
    t0 = time.time()
    for idx, a in enumerate(agents):
        for op_idx in range(ops_per_agent):
            a.set_register(f"reg_shared", f"val-{idx}-{op_idx}")
            a.add_set_element("tasks", f"task-{idx}-{op_idx}")
            a.increment_counter("total_computations", 1)
    t_ops = time.time() - t0
    total_ops = num_agents * ops_per_agent * 3
    throughput = total_ops / t_ops if t_ops > 0 else 0
    print(f"[*] Performed {total_ops} operations in {t_ops*1000:.2f}ms ({throughput:.1f} ops/sec)")

    # 2. Measure Sync Convergence Latency
    sync_engine = SyncEngine(transport)
    t_sync_start = time.time()
    applied = sync_engine.sync_all_pairs()
    t_sync = time.time() - t_sync_start
    print(f"[*] Propagated {applied} state deltas in {t_sync*1000:.2f}ms")

    # 3. Check Convergence Invariants
    converged = sync_engine.is_converged()
    print(f"[*] Convergence verified: {converged}")
    print(f"[*] Final counter value: {agents[0].doc.get_counter('total_computations').value}")
    print(f"[*] Final set size:      {len(agents[0].doc.get_set('tasks'))}")

    # 4. Measure Delta Compression Ratio
    raw_json = json.dumps(agents[0].doc.snapshot()).encode('utf-8')
    binary_delta = agents[0].generate_delta_packet(VectorClock(), binary=True)
    comp_ratio = len(raw_json) / len(binary_delta) if len(binary_delta) > 0 else 1.0
    print(f"[*] Full Snapshot Size: {len(raw_json)} bytes")
    print(f"[*] Binary Framed Delta: {len(binary_delta)} bytes (Compression ratio: {comp_ratio:.2f}x)")


if __name__ == "__main__":
    run_benchmark(num_agents=8, ops_per_agent=50)
