"""
Zero-Copy Binary Serialization & Delta Compaction Engine for Agent CRDT Sync.
"""

from __future__ import annotations
import zlib
import json
import struct
from typing import Dict, Any, List, Tuple, Optional, Set
from .vector_clock import VectorClock
from .merkle_dag import MerkleDAGNode


# 4-byte magic identifier: Agent CRDT Sync
MAGIC_HEADER = b"ACRD"
PROTOCOL_VERSION = 1

# Message types
MSG_HEARTBEAT = 0x01
MSG_DELTA_SYNC = 0x02
MSG_STATE_REQUEST = 0x03
MSG_STATE_SNAPSHOT = 0x04
MSG_MERKLE_ROOT_CHECK = 0x05


class BinarySerializer:
    """
    High-performance compact binary framing protocol with CRC32 integrity verification
    and zlib compression for large state/delta envelopes.
    """

    @staticmethod
    def pack(msg_type: int, payload: Dict[str, Any], compress: bool = True) -> bytes:
        """
        Pack dictionary into binary frame:
        [4B Magic][1B Version][1B MsgType][1B Flags][4B PayloadLen][4B CRC32][PayloadBytes]
        Flags: bit 0 = is_compressed
        """
        raw_json = json.dumps(payload, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
        flags = 0
        if compress and len(raw_json) > 64:
            payload_bytes = zlib.compress(raw_json, level=6)
            flags |= 0x01
        else:
            payload_bytes = raw_json

        payload_len = len(payload_bytes)
        crc = zlib.crc32(payload_bytes) & 0xFFFFFFFF

        header = struct.pack(">4sBBBII", MAGIC_HEADER, PROTOCOL_VERSION, msg_type, flags, payload_len, crc)
        return header + payload_bytes

    @staticmethod
    def unpack(data: bytes) -> Tuple[int, Dict[str, Any]]:
        """
        Unpack binary frame into (msg_type, payload).
        Validates magic header, protocol version, length, and CRC32 checksum.
        """
        header_size = struct.calcsize(">4sBBBII")
        if len(data) < header_size:
            raise ValueError(f"Packet too short ({len(data)} bytes < {header_size} bytes header)")

        magic, version, msg_type, flags, payload_len, expected_crc = struct.unpack(">4sBBBII", data[:header_size])

        if magic != MAGIC_HEADER:
            raise ValueError(f"Invalid magic header: {magic!r}")
        if version != PROTOCOL_VERSION:
            raise ValueError(f"Unsupported protocol version: {version}")

        payload_bytes = data[header_size:header_size + payload_len]
        if len(payload_bytes) != payload_len:
            raise ValueError(f"Truncated payload: expected {payload_len} bytes, got {len(payload_bytes)}")

        actual_crc = zlib.crc32(payload_bytes) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            raise ValueError(f"CRC32 mismatch: expected {expected_crc:#010x}, calculated {actual_crc:#010x}")

        is_compressed = bool(flags & 0x01)
        if is_compressed:
            decompressed = zlib.decompress(payload_bytes)
        else:
            decompressed = payload_bytes

        payload = json.loads(decompressed.decode('utf-8'))
        return msg_type, payload


class DeltaCompactor:
    """
    Delta state extractor & compactor.
    Computes minimal state deltas between local and remote vector clocks,
    squashing redundant register writes and filtering already-observed operations.
    """

    @staticmethod
    def compute_delta(
        local_nodes: List[MerkleDAGNode],
        remote_clock: VectorClock
    ) -> List[Dict[str, Any]]:
        """
        Extract only those DAG nodes whose author sequence or logical clock
        has not yet been observed by remote_clock.
        """
        deltas = []
        for node in local_nodes:
            author = node.author_id
            observed_seq = remote_clock.get(author)
            # If remote has not observed this sequence or is behind
            if node.sequence > observed_seq:
                deltas.append(node.to_dict())
        return deltas

    @staticmethod
    def compact_operations(nodes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Compact a list of operations by squashing multiple writes to the same register key,
        retaining only the latest causal write.
        """
        latest_registers: Dict[str, Dict[str, Any]] = {}
        other_ops: List[Dict[str, Any]] = []

        for node_dict in nodes:
            op = node_dict.get("operation", {})
            op_type = op.get("type")
            target = op.get("target")

            if op_type == "set_register" and target:
                ts = op.get("timestamp", 0.0)
                if target not in latest_registers or ts > latest_registers[target].get("operation", {}).get("timestamp", 0.0):
                    latest_registers[target] = node_dict
            else:
                other_ops.append(node_dict)

        compacted = list(latest_registers.values()) + other_ops
        # Retain original chronological / sequence order
        compacted.sort(key=lambda x: (x.get("sequence", 0), x.get("timestamp", 0.0)))
        return compacted
