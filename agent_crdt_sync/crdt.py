"""
Conflict-Free Replicated Data Types (CRDTs) for Autonomous AI Agent Swarms.
Implements state-based and delta-based CRDTs:
- LWWRegister: Last-Write-Wins Register
- LWWElementSet: Last-Write-Wins Element-Set
- ORSet: Observed-Remove Set without Tombstones
- PNCounter: Positive-Negative Distributed Counter
- CRDTDocument: Composite multi-type agent state container
"""

from __future__ import annotations
import time
import uuid
import copy
from typing import Any, Dict, Set, Tuple, Optional, Generic, TypeVar, List

T = TypeVar("T")


class LWWRegister(Generic[T]):
    """
    Last-Write-Wins Register.
    Resolves concurrent updates using monotonic wall/logical timestamps,
    with deterministic node ID tie-breaking.
    """

    def __init__(self, value: Optional[T] = None, timestamp: float = 0.0, node_id: str = ""):
        self.value: Optional[T] = value
        self.timestamp: float = float(timestamp)
        self.node_id: str = str(node_id)

    def set(self, value: T, timestamp: Optional[float] = None, node_id: str = "") -> LWWRegister[T]:
        """Update value with timestamp and node ID."""
        ts = time.time() if timestamp is None else float(timestamp)
        # Verify update dominates current value
        if (ts, node_id) >= (self.timestamp, self.node_id):
            self.value = value
            self.timestamp = ts
            self.node_id = str(node_id)
        return self

    def merge(self, other: LWWRegister[T]) -> LWWRegister[T]:
        """Merge with another LWWRegister, returning the winning register."""
        if (other.timestamp, other.node_id) > (self.timestamp, self.node_id):
            return LWWRegister(other.value, other.timestamp, other.node_id)
        return LWWRegister(self.value, self.timestamp, self.node_id)

    def as_dict(self) -> Dict[str, Any]:
        return {
            "value": self.value,
            "timestamp": self.timestamp,
            "node_id": self.node_id
        }

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> LWWRegister[Any]:
        return cls(
            value=data.get("value"),
            timestamp=data.get("timestamp", 0.0),
            node_id=data.get("node_id", "")
        )

    def __repr__(self) -> str:
        return f"LWWRegister(value={self.value!r}, ts={self.timestamp}, node={self.node_id})"


class LWWElementSet(Generic[T]):
    """
    Last-Write-Wins Element-Set (LWW-Element-Set).
    Maintains an add-set and a remove-set with timestamps for each element.
    An element is present if its latest add timestamp is greater than or equal to
    its latest remove timestamp (bias towards additions or configurable).
    """

    def __init__(self, bias: str = "add"):
        # Bias can be "add" (additions win on tie) or "remove" (removals win on tie)
        if bias not in ("add", "remove"):
            raise ValueError("Bias must be 'add' or 'remove'")
        self.bias: str = bias
        self.add_set: Dict[str, float] = {}      # element_repr -> timestamp
        self.remove_set: Dict[str, float] = {}   # element_repr -> timestamp
        self._element_cache: Dict[str, T] = {}  # element_repr -> original value

    def _elem_key(self, element: T) -> str:
        if isinstance(element, (str, int, float, bool)):
            return f"{type(element).__name__}:{element}"
        return f"obj:{repr(element)}"

    def add(self, element: T, timestamp: Optional[float] = None) -> None:
        """Add an element to the set."""
        ts = time.time() if timestamp is None else float(timestamp)
        key = self._elem_key(element)
        self.add_set[key] = max(self.add_set.get(key, 0.0), ts)
        self._element_cache[key] = element

    def remove(self, element: T, timestamp: Optional[float] = None) -> None:
        """Remove an element from the set."""
        ts = time.time() if timestamp is None else float(timestamp)
        key = self._elem_key(element)
        self.remove_set[key] = max(self.remove_set.get(key, 0.0), ts)
        self._element_cache[key] = element

    def contains(self, element: T) -> bool:
        """Check if an element is in the set."""
        key = self._elem_key(element)
        add_ts = self.add_set.get(key)
        if add_ts is None:
            return False
        rem_ts = self.remove_set.get(key, 0.0)
        if self.bias == "add":
            return add_ts >= rem_ts
        else:
            return add_ts > rem_ts

    def elements(self) -> List[T]:
        """Return all active elements in the set."""
        result = []
        for key in list(self.add_set.keys()):
            add_ts = self.add_set[key]
            rem_ts = self.remove_set.get(key, 0.0)
            is_present = (add_ts >= rem_ts) if self.bias == "add" else (add_ts > rem_ts)
            if is_present and key in self._element_cache:
                result.append(self._element_cache[key])
        return result

    def merge(self, other: LWWElementSet[T]) -> LWWElementSet[T]:
        """Merge with another LWWElementSet."""
        merged = LWWElementSet[T](bias=self.bias)
        # Merge add sets
        all_add_keys = set(self.add_set.keys()) | set(other.add_set.keys())
        for k in all_add_keys:
            merged.add_set[k] = max(self.add_set.get(k, 0.0), other.add_set.get(k, 0.0))
        # Merge remove sets
        all_rem_keys = set(self.remove_set.keys()) | set(other.remove_set.keys())
        for k in all_rem_keys:
            merged.remove_set[k] = max(self.remove_set.get(k, 0.0), other.remove_set.get(k, 0.0))
        # Merge cache
        merged._element_cache = {**self._element_cache, **other._element_cache}
        return merged

    def as_dict(self) -> Dict[str, Any]:
        return {
            "bias": self.bias,
            "add_set": self.add_set,
            "remove_set": self.remove_set,
            "element_cache": {k: repr(v) for k, v in self._element_cache.items()}
        }

    def __len__(self) -> int:
        return len(self.elements())

    def __contains__(self, element: T) -> bool:
        return self.contains(element)


class ORSet(Generic[T]):
    """
    Observed-Remove Set (OR-Set) without Tombstones.
    Each addition generates a unique cryptographic/UUID tag: (element, tag).
    When removing an element, all tags observed locally for that element are removed.
    An element is present if there is at least one active (element, tag) pair.
    
    Zero-Tombstone Compaction:
    Instead of accumulating tombstones indefinitely, removals prune matching tags directly.
    When synchronizing deltas, tags present in the delta addition set are merged,
    and removed tags are communicated via an observed delta removal tag list.
    """

    def __init__(self):
        # Map of element_repr -> Set[tag]
        self._entries: Dict[str, Set[str]] = {}
        self._values: Dict[str, T] = {}

    def _elem_key(self, element: T) -> str:
        if isinstance(element, (str, int, float, bool)):
            return f"{type(element).__name__}:{element}"
        return f"obj:{repr(element)}"

    def add(self, element: T, tag: Optional[str] = None) -> str:
        """Add an element and return the generated tag."""
        key = self._elem_key(element)
        entry_tag = tag or uuid.uuid4().hex
        if key not in self._entries:
            self._entries[key] = set()
        self._entries[key].add(entry_tag)
        self._values[key] = element
        return entry_tag

    def remove(self, element: T) -> Set[str]:
        """
        Remove all currently observed tags for the element.
        Returns the set of observed tags that were removed.
        """
        key = self._elem_key(element)
        removed_tags = self._entries.pop(key, set())
        if key in self._values and not self._entries.get(key):
            del self._values[key]
        return removed_tags

    def contains(self, element: T) -> bool:
        """Check if an element has at least one active tag."""
        key = self._elem_key(element)
        return bool(self._entries.get(key))

    def elements(self) -> List[T]:
        """List all active elements in the set."""
        return [self._values[k] for k in self._entries.keys() if self._entries[k]]

    def get_all_tags(self) -> Dict[str, Set[str]]:
        """Return mapping of element keys to their active tags."""
        return {k: set(v) for k, v in self._entries.items() if v}

    def merge(self, other: ORSet[T]) -> ORSet[T]:
        """
        State-based union merge of two OR-Sets.
        Active elements are the union of elements and their surviving tags.
        """
        merged = ORSet[T]()
        all_keys = set(self._entries.keys()) | set(other._entries.keys())
        for k in all_keys:
            my_tags = self._entries.get(k, set())
            other_tags = other._entries.get(k, set())
            union_tags = my_tags | other_tags
            if union_tags:
                merged._entries[k] = union_tags
                val = self._values.get(k, other._values.get(k))
                if val is not None:
                    merged._values[k] = val
        return merged

    def apply_delta(self, additions: Dict[T, Set[str]], removals: Dict[T, Set[str]]) -> None:
        """
        Apply delta additions and removals.
        Additions: element -> set_of_tags
        Removals: element -> set_of_observed_tags
        """
        # Apply removals
        for elem, tags_to_remove in removals.items():
            key = self._elem_key(elem)
            if key in self._entries:
                self._entries[key].difference_update(tags_to_remove)
                if not self._entries[key]:
                    del self._entries[key]
                    self._values.pop(key, None)

        # Apply additions
        for elem, new_tags in additions.items():
            key = self._elem_key(elem)
            if key not in self._entries:
                self._entries[key] = set()
            self._entries[key].update(new_tags)
            self._values[key] = elem

    def as_dict(self) -> Dict[str, Any]:
        return {
            "entries": {k: list(v) for k, v in self._entries.items()},
            "values": {k: repr(v) for k, v in self._values.items()}
        }

    def __len__(self) -> int:
        return len(self.elements())

    def __contains__(self, element: T) -> bool:
        return self.contains(element)


class PNCounter:
    """
    Positive-Negative Counter (PN-Counter) CRDT.
    Enables distributed agents to increment and decrement a shared counter
    without coordination, converging deterministically.
    """

    def __init__(self, node_id: str = ""):
        self.node_id = str(node_id)
        # node_id -> positive increment count
        self.p_counts: Dict[str, int] = {}
        # node_id -> negative decrement count
        self.n_counts: Dict[str, int] = {}

    def increment(self, amount: int = 1, node_id: Optional[str] = None) -> int:
        """Increment counter for the given or default node ID."""
        if amount <= 0:
            raise ValueError(f"Increment amount must be positive, got {amount}")
        nid = str(node_id or self.node_id)
        self.p_counts[nid] = self.p_counts.get(nid, 0) + amount
        return self.value

    def decrement(self, amount: int = 1, node_id: Optional[str] = None) -> int:
        """Decrement counter for the given or default node ID."""
        if amount <= 0:
            raise ValueError(f"Decrement amount must be positive, got {amount}")
        nid = str(node_id or self.node_id)
        self.n_counts[nid] = self.n_counts.get(nid, 0) + amount
        return self.value

    @property
    def value(self) -> int:
        """Compute the current counter value."""
        pos = sum(self.p_counts.values())
        neg = sum(self.n_counts.values())
        return pos - neg

    def merge(self, other: PNCounter) -> PNCounter:
        """Merge with another PNCounter using component-wise maximum."""
        merged = PNCounter(node_id=self.node_id)
        all_p_nodes = set(self.p_counts.keys()) | set(other.p_counts.keys())
        for nid in all_p_nodes:
            merged.p_counts[nid] = max(self.p_counts.get(nid, 0), other.p_counts.get(nid, 0))
        all_n_nodes = set(self.n_counts.keys()) | set(other.n_counts.keys())
        for nid in all_n_nodes:
            merged.n_counts[nid] = max(self.n_counts.get(nid, 0), other.n_counts.get(nid, 0))
        return merged

    def as_dict(self) -> Dict[str, Any]:
        return {
            "p_counts": copy.deepcopy(self.p_counts),
            "n_counts": copy.deepcopy(self.n_counts),
            "value": self.value
        }

    def __repr__(self) -> str:
        return f"PNCounter(val={self.value}, P={self.p_counts}, N={self.n_counts})"


class CRDTDocument:
    """
    Composite Multi-Type CRDT Document representing agent swarm shared memory.
    Manages named LWW registers, OR-Sets, and PN-Counters under a unified schema.
    """

    def __init__(self, doc_id: str, node_id: str):
        self.doc_id: str = str(doc_id)
        self.node_id: str = str(node_id)
        self.registers: Dict[str, LWWRegister[Any]] = {}
        self.sets: Dict[str, ORSet[Any]] = {}
        self.counters: Dict[str, PNCounter] = {}

    def get_register(self, key: str, default: Any = None) -> Any:
        reg = self.registers.get(key)
        return reg.value if reg else default

    def set_register(self, key: str, value: Any, timestamp: Optional[float] = None, node_id: Optional[str] = None) -> None:
        nid = str(node_id or self.node_id)
        if key not in self.registers:
            self.registers[key] = LWWRegister(node_id=nid)
        self.registers[key].set(value, timestamp=timestamp, node_id=nid)

    def get_set(self, key: str) -> ORSet[Any]:
        if key not in self.sets:
            self.sets[key] = ORSet()
        return self.sets[key]

    def get_counter(self, key: str) -> PNCounter:
        if key not in self.counters:
            self.counters[key] = PNCounter(node_id=self.node_id)
        return self.counters[key]

    def merge(self, other: CRDTDocument) -> CRDTDocument:
        """Merge another CRDTDocument into a unified converged document."""
        merged = CRDTDocument(doc_id=self.doc_id, node_id=self.node_id)
        
        # Merge registers
        all_reg_keys = set(self.registers.keys()) | set(other.registers.keys())
        for k in all_reg_keys:
            if k in self.registers and k in other.registers:
                merged.registers[k] = self.registers[k].merge(other.registers[k])
            elif k in self.registers:
                merged.registers[k] = copy.deepcopy(self.registers[k])
            else:
                merged.registers[k] = copy.deepcopy(other.registers[k])

        # Merge sets
        all_set_keys = set(self.sets.keys()) | set(other.sets.keys())
        for k in all_set_keys:
            if k in self.sets and k in other.sets:
                merged.sets[k] = self.sets[k].merge(other.sets[k])
            elif k in self.sets:
                merged.sets[k] = copy.deepcopy(self.sets[k])
            else:
                merged.sets[k] = copy.deepcopy(other.sets[k])

        # Merge counters
        all_ctr_keys = set(self.counters.keys()) | set(other.counters.keys())
        for k in all_ctr_keys:
            if k in self.counters and k in other.counters:
                merged.counters[k] = self.counters[k].merge(other.counters[k])
            elif k in self.counters:
                merged.counters[k] = copy.deepcopy(self.counters[k])
            else:
                merged.counters[k] = copy.deepcopy(other.counters[k])

        return merged

    def snapshot(self) -> Dict[str, Any]:
        """Produce an inspectable dictionary snapshot of the document."""
        return {
            "doc_id": self.doc_id,
            "node_id": self.node_id,
            "registers": {k: reg.as_dict() for k, reg in self.registers.items()},
            "sets": {k: s.elements() for k, s in self.sets.items()},
            "counters": {k: c.value for k, c in self.counters.items()}
        }
