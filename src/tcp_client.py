"""TCP (SOCK_STREAM) Chat & Benchmark Client."""

from __future__ import annotations

import argparse
import socket
import sys
import threading
import time
from typing import Any

from protocol import (
    DEFAULT_TCP_PORT,
    TCP_MIN_HEADER_BYTES,
    TCPStreamReader,
    encode_message,
    send_all_tcp,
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


def _connect_tcp(
    host: str, port: int, timeout: float, nodelay: bool
) -> tuple[socket.socket, TCPStreamReader]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    if nodelay:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.connect((host, port))
    return sock, TCPStreamReader(sock)


def run_chat(
    host: str,
    port: int,
    user: str,
    timeout: float = 2.0,
    nodelay: bool = False,
) -> None:
    """Run interactive CLI chat over TCP."""
    sock, reader = _connect_tcp(host, port, timeout=max(timeout, 2.0), nodelay=nodelay)
    sock.settimeout(0.5)

    stop_event = threading.Event()
    stats_lock = threading.Lock()
    sent_perf_ns: dict[int, int] = {}
    rtts_ms: list[float] = []
    sent_count = 0
    acked_count = 0

    join_pkt = encode_message("JOIN", 0, user, "join")
    send_all_tcp(sock, join_pkt)

    # Wait briefly for JOIN ACK before launching background receiver.
    deadline = time.perf_counter() + max(timeout, 2.0)
    while time.perf_counter() < deadline:
        try:
            ack = reader.recv_message()
        except socket.timeout:
            continue
        if ack is None:
            print("[TCP Chat] Connection closed by server.")
            sock.close()
            return
        if ack.msg_type == "ACK":
            break

    print(
        f"[TCP Chat] Connected to {host}:{port} as '{user}'. "
        "Type messages to send, /stats for RTT stats, /quit to exit."
    )

    def receiver_loop() -> None:
        nonlocal acked_count
        while not stop_event.is_set():
            try:
                msg = reader.recv_message()
            except socket.timeout:
                continue
            except OSError:
                break
            if msg is None:
                if not stop_event.is_set():
                    print("\n[TCP Chat] Disconnected from server.")
                stop_event.set()
                break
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
                    send_all_tcp(sock, leave_pkt)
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
            send_all_tcp(sock, pkt)
    except OSError as exc:
        print(f"[TCP Chat] Socket error: {exc}")
    finally:
        stop_event.set()
        try:
            sock.close()
        except OSError:
            pass
        recv_thread.join(timeout=1.0)
        print("[TCP Chat] Closed.")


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
    nodelay: bool,
    quiet: bool,
) -> dict[str, Any]:
    sock, reader = _connect_tcp(host, port, timeout=max(timeout, 2.0), nodelay=nodelay)
    try:
        start_payload = f"{scenario}|{count}|{size}|{mode}"
        send_all_tcp(sock, encode_message("BENCH_START", 0, user, start_payload))
        ack = reader.recv_message()
        if ack is None or ack.msg_type != "ACK":
            raise RuntimeError("TCP server did not acknowledge BENCH_START")

        workload = generate_workload(count, size)
        rtts_ms: list[float] = []
        acked_count = 0
        total_app_bytes_sent = 0

        t_start = time.perf_counter()
        for seq, body in workload:
            pkt = encode_message("MSG", seq, user, body)
            total_app_bytes_sent += len(pkt)
            t0 = time.perf_counter_ns()
            send_all_tcp(sock, pkt)

            if mode == "rtt":
                while True:
                    resp = reader.recv_message()
                    if resp is None:
                        raise RuntimeError("TCP connection closed unexpectedly during RTT benchmark")
                    if resp.msg_type == "ACK" and resp.seq == seq:
                        rtts_ms.append((time.perf_counter_ns() - t0) / 1e6)
                        acked_count += 1
                        break

            if interval > 0:
                time.sleep(interval)

        t_end = time.perf_counter()
        send_all_tcp(sock, encode_message("BENCH_END", count + 1, user, scenario))

        report_payload = ""
        while True:
            resp = reader.recv_message()
            if resp is None:
                raise RuntimeError("TCP connection closed before receiving BENCH_REPORT")
            if resp.msg_type == "BENCH_REPORT":
                report_payload = resp.payload
                break

        row = build_benchmark_row(
            protocol="TCP",
            scenario=scenario,
            label=label,
            host=host,
            port=port,
            mode=mode,
            sent_count=count,
            acked_count=acked_count,
            payload_size_bytes=size,
            total_app_bytes_sent=total_app_bytes_sent,
            min_header_bytes=TCP_MIN_HEADER_BYTES,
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


def run_tcp_benchmark(
    *,
    host: str,
    port: int,
    user: str,
    scenario: str = "rtt",
    count: int | None = None,
    size: int | None = None,
    interval: float | None = None,
    timeout: float = 2.0,
    label: str = "normal",
    out_csv: str = "analysis/results.csv",
    nodelay: bool = False,
    quiet: bool = False,
) -> list[dict[str, Any]]:
    """Run one or all benchmark scenarios over TCP and record CSV metrics."""
    targets = ALL_SCENARIO_ORDER if scenario == "all" else [scenario]
    rows: list[dict[str, Any]] = []
    for idx, scen_name in enumerate(targets):
        cfg = SCENARIOS[scen_name]
        eff_count = count if count is not None else int(cfg["count"])
        eff_size = size if size is not None else int(cfg["size"])
        eff_interval = interval if interval is not None else float(cfg["interval"])
        eff_mode = str(cfg["mode"])

        if not quiet:
            print(f"[TCP Benchmark] Running '{scen_name}': {cfg['description']}", flush=True)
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
            nodelay=nodelay,
            quiet=quiet,
        )
        rows.append(row)
        if idx + 1 < len(targets):
            time.sleep(0.15)
    return rows


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="TCP Chat & Benchmark Client")
    parser.add_argument("--host", default="127.0.0.1", help="Server IP address (default: 127.0.0.1)")
    parser.add_argument(
        "--port", type=int, default=DEFAULT_TCP_PORT, help=f"Server port (default: {DEFAULT_TCP_PORT})"
    )
    parser.add_argument("--user", default="alice", help="Username for chat/benchmark (default: alice)")
    parser.add_argument(
        "--nodelay",
        action="store_true",
        help="Enable TCP_NODELAY (disable Nagle's algorithm)",
    )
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
    parser.add_argument("--timeout", type=float, default=2.0, help="Socket timeout in seconds (default: 2.0)")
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
            nodelay=args.nodelay,
        )
    else:
        run_tcp_benchmark(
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
            nodelay=args.nodelay,
        )


if __name__ == "__main__":
    main()
