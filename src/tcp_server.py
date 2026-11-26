"""TCP (SOCK_STREAM) Chat & Benchmark Server."""

from __future__ import annotations

import argparse
import socket
import threading
from typing import Any

from protocol import (
    DEFAULT_TCP_PORT,
    TCPStreamReader,
    encode_message,
    send_all_tcp,
)
from workload import BenchSession, parse_bench_start_payload


class TCPChatServer:
    """Multi-client TCP chat and benchmark server using SOCK_STREAM."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = DEFAULT_TCP_PORT,
        nodelay: bool = False,
        verbose: bool = False,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.nodelay = nodelay
        self.verbose = verbose
        self.quiet = quiet

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._clients: dict[socket.socket, dict[str, Any]] = {}
        self._threads: list[threading.Thread] = []

    @property
    def bound_port(self) -> int:
        if self._sock is None:
            return self.port
        return int(self._sock.getsockname()[1])

    def _log(self, text: str) -> None:
        if not self.quiet:
            print(text, flush=True)

    def start(self) -> None:
        """Bind and start listening on the TCP socket."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if self.nodelay:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.bind((self.host, self.port))
        sock.listen(32)
        sock.settimeout(0.5)
        self._sock = sock
        self._stop_event.clear()
        self._log(
            f"[TCP Server] Listening on {self.host}:{self.bound_port} "
            f"(nodelay={self.nodelay})"
        )

    def serve_forever(self) -> None:
        """Accept incoming TCP client connections until stop() is called."""
        if self._sock is None:
            self.start()
        assert self._sock is not None
        try:
            while not self._stop_event.is_set():
                try:
                    conn, addr = self._sock.accept()
                except socket.timeout:
                    continue
                except OSError:
                    break
                if self.nodelay:
                    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                conn.settimeout(0.5)
                thread = threading.Thread(
                    target=self._handle_client,
                    args=(conn, addr),
                    daemon=True,
                )
                with self._lock:
                    self._threads = [t for t in self._threads if t.is_alive()]
                    self._threads.append(thread)
                thread.start()
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop accepting connections and close all active sockets."""
        self._stop_event.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass
        with self._lock:
            client_socks = list(self._clients.keys())
            self._clients.clear()
        for csock in client_socks:
            try:
                csock.close()
            except OSError:
                pass

    def _broadcast(self, data: bytes, exclude: socket.socket | None = None) -> None:
        with self._lock:
            targets = [c for c in self._clients if c is not exclude]
        dead: list[socket.socket] = []
        for client_sock in targets:
            try:
                send_all_tcp(client_sock, data)
            except OSError:
                dead.append(client_sock)
        if dead:
            with self._lock:
                for client_sock in dead:
                    self._clients.pop(client_sock, None)

    def _handle_client(self, conn: socket.socket, addr: tuple[str, int]) -> None:
        reader = TCPStreamReader(conn)
        bench = BenchSession()
        joined_user: str | None = None

        try:
            while not self._stop_event.is_set():
                try:
                    msg = reader.recv_message()
                except socket.timeout:
                    continue
                except OSError:
                    break

                if msg is None:
                    break

                if msg.msg_type == "BENCH_START":
                    scenario, expected_count, size, mode = parse_bench_start_payload(
                        msg.payload
                    )
                    bench.start(
                        scenario=scenario,
                        expected_count=expected_count,
                        payload_size=size,
                        mode=mode,
                        run_id=msg.timestamp_ns,
                    )
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        "OK",
                        timestamp_ns=msg.timestamp_ns,
                    )
                    send_all_tcp(conn, ack)
                    continue

                if msg.msg_type == "BENCH_END":
                    report, _ = bench.finish()
                    resp = encode_message(
                        "BENCH_REPORT",
                        msg.seq,
                        "server",
                        report,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    send_all_tcp(conn, resp)
                    self._log(
                        f"[TCP Bench] {addr[0]}:{addr[1]} scenario={bench.scenario} -> {report}"
                    )
                    continue

                if bench.active and msg.msg_type == "MSG":
                    bench.record_message(msg)
                    if self.verbose:
                        self._log(
                            f"[TCP Bench MSG] seq={msg.seq} bytes={msg.raw_size} "
                            f"crc_ok={msg.crc_valid}"
                        )
                    if bench.mode == "rtt":
                        ack_payload = "OK" if msg.crc_valid else "CRC_ERR"
                        ack = encode_message(
                            "ACK",
                            msg.seq,
                            "server",
                            ack_payload,
                            timestamp_ns=msg.timestamp_ns,
                        )
                        send_all_tcp(conn, ack)
                    continue

                if msg.msg_type == "JOIN":
                    joined_user = msg.sender
                    with self._lock:
                        self._clients[conn] = {"addr": addr, "user": joined_user}
                    self._log(f"[TCP Chat] {joined_user} ({addr[0]}:{addr[1]}) joined")
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        "OK",
                        timestamp_ns=msg.timestamp_ns,
                    )
                    send_all_tcp(conn, ack)
                    notice = encode_message(
                        "SYSTEM", 0, "server", f"{joined_user} joined the chat"
                    )
                    self._broadcast(notice, exclude=conn)
                    continue

                if msg.msg_type == "MSG":
                    if joined_user is None:
                        joined_user = msg.sender
                        with self._lock:
                            self._clients[conn] = {"addr": addr, "user": joined_user}
                    ack_payload = "OK" if msg.crc_valid else "CRC_ERR"
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        ack_payload,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    send_all_tcp(conn, ack)
                    self._log(
                        f"[TCP Chat] [{msg.sender}#{msg.seq}] ({msg.raw_size}B, "
                        f"crc={'OK' if msg.crc_valid else 'ERR'}): {msg.payload}"
                    )
                    relay = encode_message(
                        "MSG",
                        msg.seq,
                        msg.sender,
                        msg.payload,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._broadcast(relay, exclude=conn)
                    continue

                if msg.msg_type == "LEAVE":
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        "OK",
                        timestamp_ns=msg.timestamp_ns,
                    )
                    try:
                        send_all_tcp(conn, ack)
                    except OSError:
                        pass
                    break
        except OSError:
            pass
        finally:
            removed = None
            with self._lock:
                removed = self._clients.pop(conn, None)
            if removed is not None:
                user = removed["user"]
                self._log(f"[TCP Chat] {user} ({addr[0]}:{addr[1]}) left")
                notice = encode_message("SYSTEM", 0, "server", f"{user} left the chat")
                self._broadcast(notice, exclude=conn)
            try:
                conn.close()
            except OSError:
                pass


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="TCP Chat & Benchmark Server")
    parser.add_argument("--host", default="0.0.0.0", help="Bind IP address (default: 0.0.0.0)")
    parser.add_argument(
        "--port", type=int, default=DEFAULT_TCP_PORT, help=f"Bind port (default: {DEFAULT_TCP_PORT})"
    )
    parser.add_argument(
        "--nodelay",
        action="store_true",
        help="Enable TCP_NODELAY (disable Nagle's algorithm)",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print every benchmark message received",
    )
    return parser


def main() -> None:
    args = build_arg_parser().parse_args()
    server = TCPChatServer(
        host=args.host,
        port=args.port,
        nodelay=args.nodelay,
        verbose=args.verbose,
    )
    try:
        server.start()
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[TCP Server] Shutting down...")
        server.stop()


if __name__ == "__main__":
    main()
