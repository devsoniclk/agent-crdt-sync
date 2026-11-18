"""
Vector Clock implementation for causal ordering across autonomous AI agent swarms.
"""

from __future__ import annotations
import copy
from typing import Dict, Any, Optional, Tuple, Iterable


class VectorClock:
    """
    Causal Vector Clock tracking logical timestamps across distributed agent nodes.
    Supports causal comparison, concurrent fork detection, merge, and serialization.
    """

    def __init__(self, clock_dict: Optional[Dict[str, int]] = None):
        self._clock: Dict[str, int] = {}
        if clock_dict:
            for k, v in clock_dict.items():
                if isinstance(v, int) and v >= 0:
                    self._clock[str(k)] = v
                else:
                    raise ValueError(f"Clock value for node '{k}' must be non-negative integer, got {v}")

    def increment(self, node_id: str, amount: int = 1) -> VectorClock:
        """Increment the logical clock for the specified node."""
        if amount <= 0:
            raise ValueError(f"Increment amount must be positive, got {amount}")
        node_str = str(node_id)
        self._clock[node_str] = self._clock.get(node_str, 0) + amount
        return self

    def get(self, node_id: str) -> int:
        """Get the clock value for a node ID."""
        return self._clock.get(str(node_id), 0)

    def set(self, node_id: str, value: int) -> None:
        """Set the clock value for a node ID."""
        if value < 0:
            raise ValueError(f"Clock value must be non-negative, got {value}")
        self._clock[str(node_id)] = value

    def nodes(self) -> Iterable[str]:
        """Return all node IDs tracked by this clock."""
        return self._clock.keys()

    def as_dict(self) -> Dict[str, int]:
        """Return a copy of the underlying dictionary."""
        return copy.deepcopy(self._clock)

    def copy(self) -> VectorClock:
        """Create a deep copy of this vector clock."""
        return VectorClock(self._clock)

    def merge(self, other: VectorClock) -> VectorClock:
        """
        Merge with another vector clock by taking the component-wise maximum.
        Returns a new merged VectorClock instance.
        """
        merged = copy.deepcopy(self._clock)
        for node, val in other._clock.items():
            merged[node] = max(merged.get(node, 0), val)
        return VectorClock(merged)

    def is_causally_prior(self, other: VectorClock) -> bool:
        """
        Returns True if self <= other and self != other.
        (self strictly happened before other).
        """
        return self <= other and self != other

    def is_concurrent(self, other: VectorClock) -> bool:
        """
        Returns True if neither clock dominates the other.
        Indicates concurrent updates requiring CRDT conflict resolution.
        """
        return not (self <= other) and not (other <= self)

    def causal_relation(self, other: VectorClock) -> str:
        """
        Returns one of: 'EQUAL', 'BEFORE', 'AFTER', 'CONCURRENT'.
        """
        if self == other:
            return "EQUAL"
        if self <= other:
            return "BEFORE"
        if other <= self:
            return "AFTER"
        return "CONCURRENT"

    def distance(self, other: VectorClock) -> int:
        """
        Compute the Manhattan distance (total missed ticks) between two clocks.
        """
        all_nodes = set(self._clock.keys()) | set(other._clock.keys())
        return sum(abs(self.get(n) - other.get(n)) for n in all_nodes)

    def __eq__(self, other: Any) -> bool:
        if not isinstance(other, VectorClock):
            return False
        all_nodes = set(self._clock.keys()) | set(other._clock.keys())
        return all(self.get(n) == other.get(n) for n in all_nodes)

    def __le__(self, other: Any) -> bool:
        if not isinstance(other, VectorClock):
            return NotImplemented
        all_nodes = set(self._clock.keys()) | set(other._clock.keys())
        return all(self.get(n) <= other.get(n) for n in all_nodes)

    def __lt__(self, other: Any) -> bool:
        return self <= other and self != other

    def __ge__(self, other: Any) -> bool:
        if not isinstance(other, VectorClock):
            return NotImplemented
        return other <= self

    def __gt__(self, other: Any) -> bool:
        return other < self

    def __repr__(self) -> str:
        items = sorted(self._clock.items())
        return f"VectorClock({dict(items)})"
