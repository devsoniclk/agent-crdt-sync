# agent-crdt-sync

[![CI](https://github.com/devsoniclk/agent-crdt-sync/actions/workflows/ci.yml/badge.svg)](https://github.com/devsoniclk/agent-crdt-sync/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Coverage](https://img.shields.io/badge/coverage-93%25-brightgreen.svg)]()

> **Decentralized Conflict-Free Replicated Data Type (CRDT) State Synchronization Engine for Autonomous AI Agent Swarms.**

`agent-crdt-sync` enables distributed, autonomous AI agents to collaborate, mutate shared memory, and synchronize state across peer-to-peer (P2P) topologies without central coordinator bottlenecks or merge conflicts. It combines state-based and delta-based CRDTs with a cryptographic Merkle-DAG causal tree, vector clocks, and Byzantine fault defense to guarantee eventual consistency and tamper resistance.

---

## Key Features

- **Multi-Type CRDT Library**:
  - **`LWWRegister`**: Last-Write-Wins Register with sub-millisecond logical timestamps and deterministic node ID tie-breaking.
  - **`LWWElementSet`**: Last-Write-Wins Element-Set with configurable bias (`add` vs `remove`).
  - **`ORSet`**: Observed-Remove Set **without tombstones** (tag-based additions and removals with zero memory bloat from dead markers).
  - **`PNCounter`**: Positive-Negative Distributed Counter supporting concurrent multi-agent increments and decrements.
  - **`CRDTDocument`**: Composite state container aggregating registers, sets, and counters under a unified schema.
- **Cryptographic Merkle-DAG Causal Vector Tree**:
  - Immutable execution blocks linked by parent digests, Lamport sequences, and vector clocks.
  - Pairwise Merkle root state proofs validating swarm tip consistency and detecting fork drift.
- **Anti-Entropy Gossip & Delta Compaction**:
  - Computes minimal causal deltas based on peer vector clocks to avoid redundant full-state transfers.
  - Squashes consecutive transient register mutations into single causal updates.
- **Zero-Copy Compact Binary Framing**:
  - Binary frame packing with magic headers (`ACRD`), versioning, CRC32 checksum verification, and automatic zlib compression for high-volume state transfers.
- **Byzantine Fault & Anomaly Defense**:
  - Monotonicity checks preventing sequence tampering.
  - Timestamp drift bounding and automatic quarantining of rogue/corrupted agent nodes.
- **High-Throughput Performance**:
  - In-memory execution exceeding **60,000 ops/second** on standard Python runtimes with zero external runtime dependencies.

---

## Architecture Overview

```
                                +---------------------------+
                                |  Autonomous Agent Swarm   |
                                +---------------------------+
                                  /           |           \
                       +------------+   +------------+   +------------+
                       | PeerNode 1 |   | PeerNode 2 |   | PeerNode 3 |
                       +------------+   +------------+   +------------+
                       | CRDT Doc   |   | CRDT Doc   |   | CRDT Doc   |
                       | VectorClock|   | VectorClock|   | VectorClock|
                       | Merkle-DAG |   | Merkle-DAG |   | Merkle-DAG |
                       +------------+   +------------+   +------------+
                             \                |                /
                              +---------------+---------------+
                                              |
                                 P2P Anti-Entropy Gossip
                               (Zero-Copy Binary Framed)
                                              |
                               +-----------------------------+
                               |    Byzantine State Filter   |
                               |    - Vector Clock Sanity    |
                               |    - Merkle Root Consensus  |
                               +-----------------------------+
```

---

## Quickstart

### 1. Installation

```bash
git clone https://github.com/devsoniclk/agent-crdt-sync.git
cd agent-crdt-sync
pip install -e .
```

### 2. Python SDK

```python
from agent_crdt_sync.mesh import PeerNode, InMemoryTransport, SyncEngine

# 1. Initialize P2P transport and agent nodes
transport = InMemoryTransport()
agent_a = PeerNode("agent-researcher")
agent_b = PeerNode("agent-engineer")
transport.register_node(agent_a)
transport.register_node(agent_b)

# 2. Perform concurrent mutations without locking
agent_a.set_register("current_goal", "Synthesize findings")
agent_a.add_set_element("completed_tasks", "paper_review")

agent_b.increment_counter("tests_passed", 42)
agent_b.add_set_element("completed_tasks", "core_kernel")

# 3. Synchronize state over anti-entropy gossip
sync_engine = SyncEngine(transport)
sync_engine.sync_all_pairs()

# 4. Verify 100% convergence across agents
assert sync_engine.is_converged()
assert agent_a.get_merkle_root() == agent_b.get_merkle_root()
assert agent_a.get_state_commitment() == agent_b.get_state_commitment()

print("Converged Tasks:", agent_a.doc.get_set("completed_tasks").elements())
print("Total Tests:", agent_a.doc.get_counter("tests_passed").value)
```

### 3. CLI Usage

Display system capabilities:
```bash
agent-crdt-sync info
```

Run multi-agent convergence simulation:
```bash
agent-crdt-sync simulate --agents 5 --ops 20
```

Simulate split-brain network partition and recovery:
```bash
agent-crdt-sync simulate --agents 6 --ops 15 --partition
```

Run high-throughput throughput benchmark:
```bash
agent-crdt-sync benchmark --rounds 1000
```

---

## Performance Benchmarks

| Metric | Result | Environment |
| :--- | :--- | :--- |
| **Operation Throughput** | ~63,000 ops/sec | Python 3.13 (Apple Silicon M-series) |
| **Gossip Sync Latency (10 nodes)** | < 350 ms for 8,000+ deltas | In-Memory Async / Stream Transport |
| **Convergence Consistency** | 100% Deterministic | Rigorously tested under split-brain partitions |
| **Test Coverage** | 93% (51/51 passing tests) | `pytest` + `pytest-cov` |

---

## Verification & Testing

Run the full automated test suite:

```bash
pytest --cov=agent_crdt_sync --cov-report=term-missing
```

---

## License

Apache License 2.0. Authored by [Lakshitha Dananjaya](https://github.com/devsoniclk).
