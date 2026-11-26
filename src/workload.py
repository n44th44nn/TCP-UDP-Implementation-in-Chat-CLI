"""Deterministic chat workload generator, metrics helpers, and CSV logger."""

from __future__ import annotations

import csv
import datetime as dt
import math
import statistics
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from protocol import ChatMessage, format_bench_report, header_overhead_pct, parse_bench_report

SCENARIOS: dict[str, dict[str, Any]] = {
    "rtt": {
        "mode": "rtt",
        "count": 100,
        "size": 64,
        "interval": 0.0,
        "description": "Interactive request-response chat (100 msgs, 64B) - Handshake, RTT & Header Overhead",
    },
    "burst-small": {
        "mode": "burst",
        "count": 500,
        "size": 64,
        "interval": 0.0,
        "description": "High-rate short chat burst (500 msgs, 64B) - Throughput & TCP coalescing vs UDP datagrams",
    },
    "burst-medium": {
        "mode": "burst",
        "count": 500,
        "size": 512,
        "interval": 0.0,
        "description": "Medium chat burst (500 msgs, 512B) - Throughput comparison",
    },
    "burst-large": {
        "mode": "burst",
        "count": 200,
        "size": 2048,
        "interval": 0.0,
        "description": "Large chat burst (200 msgs, 2048B > MTU) - TCP segmentation vs UDP/IP fragmentation",
    },
    "loss": {
        "mode": "rtt",
        "count": 100,
        "size": 128,
        "interval": 0.01,
        "description": "Impaired network RTT test (100 msgs, 128B) - Run under tc netem / Clumsy loss",
    },
    "loss-burst": {
        "mode": "burst",
        "count": 300,
        "size": 128,
        "interval": 0.002,
        "description": "Impaired network burst test (300 msgs, 128B) - Packet loss & ordering test",
    },
}

ALL_SCENARIO_ORDER = ["rtt", "burst-small", "burst-medium", "burst-large"]

CSV_COLUMNS = [
    "timestamp",
    "protocol",
    "scenario",
    "label",
    "host",
    "port",
    "mode",
    "sent_count",
    "acked_count",
    "server_received",
    "server_unique",
    "server_duplicates",
    "server_out_of_order",
    "server_corrupt",
    "lost_count",
    "loss_pct",
    "payload_size_bytes",
    "app_msg_bytes",
    "total_app_bytes_sent",
    "total_app_bytes_received",
    "min_header_bytes",
    "header_overhead_pct",
    "duration_s",
    "server_duration_s",
    "throughput_kbps",
    "msg_per_sec",
    "rtt_min_ms",
    "rtt_avg_ms",
    "rtt_median_ms",
    "rtt_p95_ms",
    "rtt_max_ms",
]


def generate_chat_payload(seq: int, target_bytes: int) -> str:
    """Return a deterministic ASCII chat payload of exact target_bytes (min 16)."""
    size = max(int(target_bytes), 16)
    prefix = f"[Chat #{seq:04d}] Pengujian layanan chat Jarkom TCP vs UDP | "
    if len(prefix) >= size:
        return prefix[:size]
    filler = "pesan-uji-kinetik-jaringan-0123456789-"
    repeats = ((size - len(prefix)) // len(filler)) + 1
    return (prefix + filler * repeats)[:size]


def generate_workload(count: int, target_bytes: int) -> list[tuple[int, str]]:
    """Generate an ordered list of (seq, payload) pairs for benchmarking."""
    return [(seq, generate_chat_payload(seq, target_bytes)) for seq in range(1, count + 1)]


def _percentile_sorted(sorted_vals: list[float], pct: float) -> float:
    n = len(sorted_vals)
    if n == 0:
        return 0.0
    if n == 1:
        return sorted_vals[0]
    pos = pct * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * frac


def compute_rtt_stats(rtts_ms: list[float]) -> dict[str, float]:
    """Compute min, avg, median, p95, and max RTT statistics in milliseconds."""
    if not rtts_ms:
        return {"min": 0.0, "avg": 0.0, "median": 0.0, "p95": 0.0, "max": 0.0}
    ordered = sorted(rtts_ms)
    return {
        "min": ordered[0],
        "avg": statistics.fmean(ordered),
        "median": statistics.median(ordered),
        "p95": _percentile_sorted(ordered, 0.95),
        "max": ordered[-1],
    }


def build_benchmark_row(
    *,
    protocol: str,
    scenario: str,
    label: str,
    host: str,
    port: int,
    mode: str,
    sent_count: int,
    acked_count: int,
    payload_size_bytes: int,
    total_app_bytes_sent: int,
    min_header_bytes: int,
    client_duration_s: float,
    rtts_ms: list[float],
    report_payload: str,
) -> dict[str, Any]:
    """Aggregate client and server stats into one standardized benchmark CSV row."""
    report = parse_bench_report(report_payload)
    server_received = int(report["received"])
    server_unique = int(report["unique"])
    server_duplicates = int(report["duplicates"])
    server_out_of_order = int(report["out_of_order"])
    server_corrupt = int(report["corrupt"])
    total_app_bytes_received = int(report["bytes"])
    server_duration_s = float(report["server_duration_ms"]) / 1000.0

    lost_count = max(0, sent_count - server_unique)
    loss_pct = (lost_count / sent_count * 100.0) if sent_count > 0 else 0.0
    app_msg_bytes = round(total_app_bytes_sent / sent_count) if sent_count > 0 else 0
    overhead = header_overhead_pct(min_header_bytes, app_msg_bytes)

    effective_duration_s = server_duration_s if server_duration_s > 0.0 else client_duration_s
    effective_duration_s = max(effective_duration_s, 1e-6)
    throughput_kbps = (total_app_bytes_received * 8.0 / 1000.0) / effective_duration_s
    msg_per_sec = server_unique / max(client_duration_s, 1e-6)

    rtt_stats = compute_rtt_stats(rtts_ms)
    return {
        "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "protocol": protocol,
        "scenario": scenario,
        "label": label,
        "host": host,
        "port": port,
        "mode": mode,
        "sent_count": sent_count,
        "acked_count": acked_count,
        "server_received": server_received,
        "server_unique": server_unique,
        "server_duplicates": server_duplicates,
        "server_out_of_order": server_out_of_order,
        "server_corrupt": server_corrupt,
        "lost_count": lost_count,
        "loss_pct": round(loss_pct, 3),
        "payload_size_bytes": payload_size_bytes,
        "app_msg_bytes": app_msg_bytes,
        "total_app_bytes_sent": total_app_bytes_sent,
        "total_app_bytes_received": total_app_bytes_received,
        "min_header_bytes": min_header_bytes,
        "header_overhead_pct": round(overhead, 3),
        "duration_s": round(client_duration_s, 6),
        "server_duration_s": round(server_duration_s, 6),
        "throughput_kbps": round(throughput_kbps, 3),
        "msg_per_sec": round(msg_per_sec, 3),
        "rtt_min_ms": round(rtt_stats["min"], 3),
        "rtt_avg_ms": round(rtt_stats["avg"], 3),
        "rtt_median_ms": round(rtt_stats["median"], 3),
        "rtt_p95_ms": round(rtt_stats["p95"], 3),
        "rtt_max_ms": round(rtt_stats["max"], 3),
    }


def append_result_csv(csv_path: str | Path, row: dict[str, Any]) -> None:
    """Append a benchmark result row to CSV, creating directories/header as needed."""
    path = Path(csv_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists() or path.stat().st_size == 0
    with path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def format_benchmark_summary(row: dict[str, Any]) -> str:
    """Render a readable terminal summary box for a benchmark run."""
    lines = [
        "=" * 64,
        f" Benchmark Summary: {row['protocol']} | scenario={row['scenario']} ({row['label']})",
        "-" * 64,
        f" Target          : {row['host']}:{row['port']} (mode={row['mode']})",
        f" Messages        : sent={row['sent_count']}, unique_recv={row['server_unique']}, "
        f"acked={row['acked_count']}, lost={row['lost_count']} ({row['loss_pct']:.2f}%)",
        f" Ordering/Health : duplicates={row['server_duplicates']}, "
        f"out_of_order={row['server_out_of_order']}, corrupt={row['server_corrupt']}",
        f" Sizes/Overhead  : payload={row['payload_size_bytes']} B, "
        f"app_frame={row['app_msg_bytes']} B, min_hdr={row['min_header_bytes']} B "
        f"({row['header_overhead_pct']:.2f}%)",
        f" Timing/Rate     : client={row['duration_s']:.4f}s, "
        f"server={row['server_duration_s']:.4f}s, "
        f"throughput={row['throughput_kbps']:.2f} kbps ({row['msg_per_sec']:.1f} msg/s)",
    ]
    if row["mode"] == "rtt" or row["rtt_avg_ms"] > 0:
        lines.append(
            f" RTT (ms)        : min={row['rtt_min_ms']:.3f}, avg={row['rtt_avg_ms']:.3f}, "
            f"med={row['rtt_median_ms']:.3f}, p95={row['rtt_p95_ms']:.3f}, max={row['rtt_max_ms']:.3f}"
        )
    lines.append("=" * 64)
    return "\n".join(lines)


def parse_bench_start_payload(payload: str) -> tuple[str, int, int, str]:
    """Parse 'scenario|count|size|mode' from a BENCH_START payload."""
    parts = payload.split("|")
    scenario = parts[0] if len(parts) > 0 and parts[0] else "custom"
    try:
        expected_count = int(parts[1]) if len(parts) > 1 else 0
    except ValueError:
        expected_count = 0
    try:
        payload_size = int(parts[2]) if len(parts) > 2 else 64
    except ValueError:
        payload_size = 64
    mode = parts[3] if len(parts) > 3 and parts[3] in {"rtt", "burst"} else "rtt"
    return scenario, expected_count, payload_size, mode


@dataclass
class BenchSession:
    """Server-side state for tracking one active or cached benchmark run."""

    active: bool = False
    scenario: str = ""
    expected_count: int = 0
    payload_size: int = 0
    mode: str = "rtt"
    run_id: int = 0
    received: int = 0
    seen_seqs: set[int] = field(default_factory=set)
    duplicates: int = 0
    out_of_order: int = 0
    max_seq: int = 0
    corrupt: int = 0
    bytes_received: int = 0
    first_recv_ns: int = 0
    last_recv_ns: int = 0
    cached_report: str | None = None

    def start(
        self,
        scenario: str,
        expected_count: int,
        payload_size: int,
        mode: str,
        run_id: int = 0,
    ) -> bool:
        """Initialize a benchmark session; returns False if duplicate BENCH_START retry."""
        if self.active and run_id != 0 and self.run_id == run_id:
            return False
        self.active = True
        self.scenario = scenario
        self.expected_count = expected_count
        self.payload_size = payload_size
        self.mode = mode
        self.run_id = run_id
        self.received = 0
        self.seen_seqs.clear()
        self.duplicates = 0
        self.out_of_order = 0
        self.max_seq = 0
        self.corrupt = 0
        self.bytes_received = 0
        self.first_recv_ns = 0
        self.last_recv_ns = 0
        self.cached_report = None
        return True

    def record_message(self, msg: ChatMessage) -> None:
        """Record one benchmark data message on the server."""
        now_ns = time.perf_counter_ns()
        if self.first_recv_ns == 0:
            self.first_recv_ns = now_ns
        self.last_recv_ns = now_ns
        self.received += 1
        self.bytes_received += msg.raw_size
        if not msg.crc_valid:
            self.corrupt += 1
        if msg.seq in self.seen_seqs:
            self.duplicates += 1
        else:
            self.seen_seqs.add(msg.seq)
            if msg.seq < self.max_seq:
                self.out_of_order += 1
            elif msg.seq > self.max_seq:
                self.max_seq = msg.seq

    def finish(self) -> tuple[str, bool]:
        """Finalize session and return (report_payload, is_first_finish)."""
        if not self.active and self.cached_report is not None:
            return self.cached_report, False
        duration_ms = 0.0
        if self.received >= 2 and self.last_recv_ns > self.first_recv_ns:
            duration_ms = (self.last_recv_ns - self.first_recv_ns) / 1e6
        report = format_bench_report(
            received=self.received,
            unique=len(self.seen_seqs),
            duplicates=self.duplicates,
            out_of_order=self.out_of_order,
            corrupt=self.corrupt,
            total_bytes=self.bytes_received,
            server_duration_ms=duration_ms,
        )
        self.cached_report = report
        self.active = False
        return report, True

