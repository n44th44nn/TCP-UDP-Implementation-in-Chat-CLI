"""Shared Application Layer protocol for TCP and UDP Chat & Benchmark."""

from __future__ import annotations

import socket
import time
import zlib
from dataclasses import dataclass

DEFAULT_TCP_PORT = 5000
DEFAULT_UDP_PORT = 5001
MAX_UDP_BUFFER = 65535
TCP_MIN_HEADER_BYTES = 20
UDP_HEADER_BYTES = 8

VALID_MSG_TYPES = frozenset(
    {
        "JOIN",
        "MSG",
        "ACK",
        "LEAVE",
        "SYSTEM",
        "BENCH_START",
        "BENCH_END",
        "BENCH_REPORT",
        "ERROR",
    }
)


@dataclass
class ChatMessage:
    """Decoded Application Layer message."""

    msg_type: str
    seq: int
    sender: str
    timestamp_ns: int
    crc32: str
    payload: str
    crc_valid: bool
    raw_size: int


def compute_crc32(payload: str) -> str:
    """Compute lowercase 8-char hex CRC32 checksum of a UTF-8 string."""
    checksum = zlib.crc32(payload.encode("utf-8")) & 0xFFFFFFFF
    return f"{checksum:08x}"


def escape_payload(text: str) -> str:
    """Escape backslashes and line breaks so messages stay single-line framed."""
    return (
        text.replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
    )


def unescape_payload(text: str) -> str:
    """Reverse escape_payload in a single pass."""
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == "\\" and i + 1 < n:
            nxt = text[i + 1]
            if nxt == "\\":
                out.append("\\")
                i += 2
                continue
            if nxt == "n":
                out.append("\n")
                i += 2
                continue
            if nxt == "r":
                out.append("\r")
                i += 2
                continue
        out.append(ch)
        i += 1
    return "".join(out)


def sanitize_field(text: str) -> str:
    """Sanitize header fields (sender, msg_type) that cannot contain delimiters."""
    return text.replace("|", "_").replace("\r", "_").replace("\n", "_").strip()


def encode_message(
    msg_type: str,
    seq: int,
    sender: str,
    payload: str,
    timestamp_ns: int | None = None,
) -> bytes:
    """Encode an Application Layer message into newline-terminated UTF-8 bytes."""
    clean_type = sanitize_field(msg_type).upper()
    if clean_type not in VALID_MSG_TYPES:
        raise ValueError(f"Unsupported message type: {msg_type!r}")
    clean_sender = sanitize_field(sender) or "anon"
    ts = time.time_ns() if timestamp_ns is None else int(timestamp_ns)
    wire_payload = escape_payload(payload)
    crc = compute_crc32(wire_payload)
    line = f"{clean_type}|{int(seq)}|{clean_sender}|{ts}|{crc}|{wire_payload}\n"
    return line.encode("utf-8")


def decode_message(raw: bytes) -> ChatMessage | None:
    """Decode wire bytes into a ChatMessage, returning None if structurally invalid."""
    if not raw:
        return None
    raw_size = len(raw)
    text = raw.decode("utf-8", errors="replace").rstrip("\r\n")
    parts = text.split("|", maxsplit=5)
    if len(parts) != 6:
        return None
    msg_type, seq_str, sender, ts_str, crc, wire_payload = parts
    if msg_type not in VALID_MSG_TYPES:
        return None
    try:
        seq = int(seq_str)
        timestamp_ns = int(ts_str)
    except ValueError:
        return None

    expected_crc = compute_crc32(wire_payload)
    crc_valid = crc.lower() == expected_crc
    payload = unescape_payload(wire_payload)
    return ChatMessage(
        msg_type=msg_type,
        seq=seq,
        sender=sender,
        timestamp_ns=timestamp_ns,
        crc32=crc,
        payload=payload,
        crc_valid=crc_valid,
        raw_size=raw_size,
    )


class TCPStreamReader:
    """Line-delimited message reader over a byte-oriented TCP socket."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buffer = bytearray()

    def recv_message(self, chunk_size: int = 4096) -> ChatMessage | None:
        """Read until one complete newline-delimited ChatMessage arrives, or EOF."""
        while True:
            newline_idx = self._buffer.find(b"\n")
            if newline_idx != -1:
                line = bytes(self._buffer[: newline_idx + 1])
                del self._buffer[: newline_idx + 1]
                msg = decode_message(line)
                if msg is not None:
                    return msg
                continue

            chunk = self._sock.recv(chunk_size)
            if not chunk:
                if self._buffer:
                    tail = bytes(self._buffer)
                    self._buffer.clear()
                    return decode_message(tail)
                return None
            self._buffer.extend(chunk)


def send_all_tcp(sock: socket.socket, data: bytes) -> None:
    """Send full message bytes over a TCP socket."""
    sock.sendall(data)


def header_overhead_pct(transport_header_bytes: int, app_msg_bytes: int) -> float:
    """Calculate transport header percentage out of (header + app payload)."""
    total = transport_header_bytes + app_msg_bytes
    if total <= 0:
        return 0.0
    return (transport_header_bytes / total) * 100.0


def format_bench_report(
    received: int,
    unique: int,
    duplicates: int,
    out_of_order: int,
    corrupt: int,
    total_bytes: int,
    server_duration_ms: float,
) -> str:
    """Format server-side benchmark summary into a key=value payload string."""
    return (
        f"received={received};unique={unique};duplicates={duplicates};"
        f"out_of_order={out_of_order};corrupt={corrupt};"
        f"bytes={total_bytes};server_duration_ms={server_duration_ms:.3f}"
    )


def parse_bench_report(payload: str) -> dict[str, float | int]:
    """Parse a BENCH_REPORT key=value payload into typed numeric fields."""
    int_keys = {"received", "unique", "duplicates", "out_of_order", "corrupt", "bytes"}
    result: dict[str, float | int] = {
        "received": 0,
        "unique": 0,
        "duplicates": 0,
        "out_of_order": 0,
        "corrupt": 0,
        "bytes": 0,
        "server_duration_ms": 0.0,
    }
    for item in payload.split(";"):
        if "=" not in item:
            continue
        key, val = item.split("=", maxsplit=1)
        key = key.strip()
        val = val.strip()
        if key in int_keys:
            try:
                result[key] = int(val)
            except ValueError:
                pass
        elif key == "server_duration_ms":
            try:
                result[key] = float(val)
            except ValueError:
                pass
    return result
