"""
agent-crdt-sync: Decentralized Conflict-Free Replicated Data Type (CRDT) State Synchronization Engine for Autonomous AI Agent Swarms.
"""

from .vector_clock import VectorClock
from .crdt import (
    LWWRegister,
    LWWElementSet,
    ORSet,
    PNCounter,
    CRDTDocument
)
from .merkle_dag import (
    MerkleDAGNode,
    MerkleDAGTree,
    sha256_digest
)
from .codec import (
    BinarySerializer,
    DeltaCompactor,
    MAGIC_HEADER,
    PROTOCOL_VERSION,
    MSG_DELTA_SYNC,
    MSG_HEARTBEAT
)
from .security import (
    MerkleStateVerifier,
    ByzantineFilter,
    SecurityViolation
)
from .mesh import (
    PeerNode,
    InMemoryTransport,
    SyncEngine
)

__version__ = "0.1.0"
__author__ = "Lakshitha Dananjaya (devsoniclk)"

__all__ = [
    "VectorClock",
    "LWWRegister",
    "LWWElementSet",
    "ORSet",
    "PNCounter",
    "CRDTDocument",
    "MerkleDAGNode",
    "MerkleDAGTree",
    "sha256_digest",
    "BinarySerializer",
    "DeltaCompactor",
    "MAGIC_HEADER",
    "PROTOCOL_VERSION",
    "MSG_DELTA_SYNC",
    "MSG_HEARTBEAT",
    "MerkleStateVerifier",
    "ByzantineFilter",
    "SecurityViolation",
    "PeerNode",
    "InMemoryTransport",
    "SyncEngine",
]
