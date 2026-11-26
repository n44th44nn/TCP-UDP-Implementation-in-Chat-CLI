"""UDP (SOCK_DGRAM) Chat & Benchmark Client."""

from __future__ import annotations

import argparse
import socket
import sys
import threading
import time
from typing import Any

from protocol import (
    DEFAULT_UDP_PORT,
    MAX_UDP_BUFFER,
    UDP_HEADER_BYTES,
    ChatMessage,
    decode_message,
    encode_message,
)
from workload import (
    ALL_SCENARIO_ORDER,
    SCENARIOS,
    append_result_csv,
    build_benchmark_row,
    compute_rtt_stats,
    format_benchmark_summary,
    generate_workload,
)


def _recv_udp_until(
    sock: socket.socket,
    wait_seconds: float,
    predicate: Any,
) -> ChatMessage | None:
    """Wait up to wait_seconds for a decoded UDP message matching predicate."""
    deadline = time.perf_counter() + wait_seconds
    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= 0:
            return None
        sock.settimeout(remaining)
        try:
            raw, _ = sock.recvfrom(MAX_UDP_BUFFER)
        except socket.timeout:
            return None
        msg = decode_message(raw)
        if msg is not None and predicate(msg):
            return msg


def run_chat(
    host: str,
    port: int,
    user: str,
    timeout: float = 0.5,
) -> None:
    """Run interactive CLI chat over UDP."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", 0))
    sock.settimeout(0.5)
    target = (host, port)

    stop_event = threading.Event()
    stats_lock = threading.Lock()
    sent_perf_ns: dict[int, int] = {}
    rtts_ms: list[float] = []
    sent_count = 0
    acked_count = 0

    join_pkt = encode_message("JOIN", 0, user, "join")
    sock.sendto(join_pkt, target)
    _recv_udp_until(
        sock,
        wait_seconds=max(timeout, 0.5),
        predicate=lambda m: m.msg_type == "ACK" and m.seq == 0,
    )

    print(
        f"[UDP Chat] Target {host}:{port} as '{user}' (connectionless). "
        "Type messages to send, /stats for RTT stats, /quit to exit."
    )

    def receiver_loop() -> None:
        nonlocal acked_count
        while not stop_event.is_set():
            sock.settimeout(0.5)
            try:
                raw, _ = sock.recvfrom(MAX_UDP_BUFFER)
            except socket.timeout:
                continue
            except OSError:
                break
            msg = decode_message(raw)
            if msg is None:
                continue
            if msg.msg_type == "ACK":
                with stats_lock:
                    t0 = sent_perf_ns.pop(msg.seq, None)
                    if t0 is not None:
                        rtt = (time.perf_counter_ns() - t0) / 1e6
                        rtts_ms.append(rtt)
                        acked_count += 1
                        print(f"[ACK #{msg.seq}] {msg.payload} (RTT={rtt:.2f} ms)")
            elif msg.msg_type == "SYSTEM":
                print(f"[SYSTEM] {msg.payload}")
            elif msg.msg_type == "MSG":
                crc_tag = "" if msg.crc_valid else " [CRC_ERR]"
                print(f"[{msg.sender}#{msg.seq}]{crc_tag}: {msg.payload}")

    recv_thread = threading.Thread(target=receiver_loop, daemon=True)
    recv_thread.start()

    seq = 0
    try:
        while not stop_event.is_set():
            try:
                line = sys.stdin.readline()
            except KeyboardInterrupt:
                break
            if not line:
                break
            text = line.rstrip("\r\n")
            if not text:
                continue
            if text == "/quit":
                leave_pkt = encode_message("LEAVE", seq + 1, user, "bye")
                try:
                    sock.sendto(leave_pkt, target)
                except OSError:
                    pass
                break
            if text == "/stats":
                with stats_lock:
                    stats = compute_rtt_stats(rtts_ms)
                    print(
                        f"[Stats] sent={sent_count}, acked={acked_count}, "
                        f"rtt_avg={stats['avg']:.3f}ms, rtt_min={stats['min']:.3f}ms, "
                        f"rtt_max={stats['max']:.3f}ms"
                    )
                continue

            seq += 1
            pkt = encode_message("MSG", seq, user, text)
            with stats_lock:
                sent_perf_ns[seq] = time.perf_counter_ns()
                sent_count += 1
            sock.sendto(pkt, target)
    except OSError as exc:
        print(f"[UDP Chat] Socket error: {exc}")
    finally:
        stop_event.set()
        try:
            sock.close()
        except OSError:
            pass
        recv_thread.join(timeout=1.0)
        print("[UDP Chat] Closed.")


def _run_single_scenario(
    *,
    host: str,
    port: int,
    user: str,
    scenario: str,
    count: int,
    size: int,
    interval: float,
    mode: str,
    timeout: float,
    label: str,
    out_csv: str,
    quiet: bool,
) -> dict[str, Any]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("", 0))
    target = (host, port)

    try:
        # Control handshake (retried up to 5 times so impaired links still start cleanly).
        run_ts = time.time_ns()
        start_payload = f"{scenario}|{count}|{size}|{mode}"
        start_pkt = encode_message("BENCH_START", 0, user, start_payload, timestamp_ns=run_ts)
        ctrl_wait = max(timeout, 0.5)
        started = False
        for _ in range(5):
            sock.sendto(start_pkt, target)
            ack = _recv_udp_until(
                sock,
                wait_seconds=ctrl_wait,
                predicate=lambda m: m.msg_type == "ACK" and m.seq == 0 and m.timestamp_ns == run_ts,
            )
            if ack is not None:
                started = True
                break
        if not started:
            raise RuntimeError(f"UDP server at {host}:{port} did not respond to BENCH_START")

        workload = generate_workload(count, size)
        rtts_ms: list[float] = []
        acked_count = 0
        total_app_bytes_sent = 0

        # Data transmission: strictly NO application-level retries so UDP behavior is pure.
        t_start = time.perf_counter()
        for seq, body in workload:
            pkt = encode_message("MSG", seq, user, body)
            total_app_bytes_sent += len(pkt)
            t0 = time.perf_counter_ns()
            sock.sendto(pkt, target)

            if mode == "rtt":
                ack = _recv_udp_until(
                    sock,
                    wait_seconds=timeout,
                    predicate=lambda m, expected_seq=seq: m.msg_type == "ACK"
                    and m.seq == expected_seq,
                )
                if ack is not None:
                    rtts_ms.append((time.perf_counter_ns() - t0) / 1e6)
                    acked_count += 1

            if interval > 0:
                time.sleep(interval)

        t_end = time.perf_counter()
        if mode == "burst":
            time.sleep(0.05)

        # Control teardown (retried up to 5 times; server caches report idempotently).
        end_pkt = encode_message("BENCH_END", count + 1, user, scenario)
        report_payload: str | None = None
        for _ in range(5):
            sock.sendto(end_pkt, target)
            report_msg = _recv_udp_until(
                sock,
                wait_seconds=ctrl_wait,
                predicate=lambda m: m.msg_type == "BENCH_REPORT",
            )
            if report_msg is not None:
                report_payload = report_msg.payload
                break
        if report_payload is None:
            raise RuntimeError(f"UDP server at {host}:{port} did not return BENCH_REPORT")

        row = build_benchmark_row(
            protocol="UDP",
            scenario=scenario,
            label=label,
            host=host,
            port=port,
            mode=mode,
            sent_count=count,
            acked_count=acked_count,
            payload_size_bytes=size,
            total_app_bytes_sent=total_app_bytes_sent,
            min_header_bytes=UDP_HEADER_BYTES,
            client_duration_s=t_end - t_start,
            rtts_ms=rtts_ms,
            report_payload=report_payload,
        )
        append_result_csv(out_csv, row)
        if not quiet:
            print(format_benchmark_summary(row), flush=True)
        return row
    finally:
        try:
            sock.close()
        except OSError:
            pass


def run_udp_benchmark(
    *,
    host: str,
    port: int,
    user: str,
    scenario: str = "rtt",
    count: int | None = None,
    size: int | None = None,
    interval: float | None = None,
    timeout: float = 0.5,
    label: str = "normal",
    out_csv: str = "analysis/results.csv",
    quiet: bool = False,
) -> list[dict[str, Any]]:
    """Run one or all benchmark scenarios over UDP and record CSV metrics."""
    targets = ALL_SCENARIO_ORDER if scenario == "all" else [scenario]
    rows: list[dict[str, Any]] = []
    for idx, scen_name in enumerate(targets):
        cfg = SCENARIOS[scen_name]
        eff_count = count if count is not None else int(cfg["count"])
        eff_size = size if size is not None else int(cfg["size"])
        eff_interval = interval if interval is not None else float(cfg["interval"])
        eff_mode = str(cfg["mode"])

        if not quiet:
            print(f"[UDP Benchmark] Running '{scen_name}': {cfg['description']}", flush=True)
        row = _run_single_scenario(
            host=host,
            port=port,
            user=user,
            scenario=scen_name,
            count=eff_count,
            size=eff_size,
            interval=eff_interval,
            mode=eff_mode,
            timeout=timeout,
            label=label,
            out_csv=out_csv,
            quiet=quiet,
        )
        rows.append(row)
        if idx + 1 < len(targets):
            time.sleep(0.15)
    return rows


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="UDP Chat & Benchmark Client")
    parser.add_argument("--host", default="127.0.0.1", help="Server IP address (default: 127.0.0.1)")
    parser.add_argument(
        "--port", type=int, default=DEFAULT_UDP_PORT, help=f"Server port (default: {DEFAULT_UDP_PORT})"
    )
    parser.add_argument("--user", default="alice", help="Username for chat/benchmark (default: alice)")
    parser.add_argument(
        "--mode",
        choices=["chat", "benchmark"],
        default="chat",
        help="Run mode: interactive 'chat' or automated 'benchmark' (default: chat)",
    )
    parser.add_argument(
        "--scenario",
        choices=list(SCENARIOS.keys()) + ["all"],
        default="rtt",
        help="Benchmark scenario preset (default: rtt)",
    )
    parser.add_argument("--count", type=int, default=None, help="Override message count")
    parser.add_argument("--size", type=int, default=None, help="Override payload size in bytes")
    parser.add_argument("--interval", type=float, default=None, help="Override inter-message sleep (seconds)")
    parser.add_argument("--timeout", type=float, default=0.5, help="ACK timeout in seconds (default: 0.5)")
    parser.add_argument("--label", default="normal", help="Run label for CSV/charts (e.g. normal, loss_5pct)")
    parser.add_argument("--out", default="analysis/results.csv", help="CSV output path (default: analysis/results.csv)")
    return parser


def main() -> None:
    args = build_arg_parser().parse_args()
    if args.mode == "chat":
        run_chat(
            host=args.host,
            port=args.port,
            user=args.user,
            timeout=args.timeout,
        )
    else:
        run_udp_benchmark(
            host=args.host,
            port=args.port,
            user=args.user,
            scenario=args.scenario,
            count=args.count,
            size=args.size,
            interval=args.interval,
            timeout=args.timeout,
            label=args.label,
            out_csv=args.out,
        )


if __name__ == "__main__":
    main()
