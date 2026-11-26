"""UDP (SOCK_DGRAM) Chat & Benchmark Server."""

from __future__ import annotations

import argparse
import socket
import threading

from protocol import (
    DEFAULT_UDP_PORT,
    MAX_UDP_BUFFER,
    decode_message,
    encode_message,
)
from workload import BenchSession, parse_bench_start_payload


class UDPChatServer:
    """Multi-client UDP chat and benchmark server using SOCK_DGRAM."""

    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = DEFAULT_UDP_PORT,
        verbose: bool = False,
        quiet: bool = False,
    ) -> None:
        self.host = host
        self.port = port
        self.verbose = verbose
        self.quiet = quiet

        self._sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._clients: dict[tuple[str, int], str] = {}
        self._bench_sessions: dict[tuple[str, int], BenchSession] = {}

    @property
    def bound_port(self) -> int:
        if self._sock is None:
            return self.port
        return int(self._sock.getsockname()[1])

    def _log(self, text: str) -> None:
        if not self.quiet:
            print(text, flush=True)

    def start(self) -> None:
        """Bind the UDP socket."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((self.host, self.port))
        sock.settimeout(0.5)
        self._sock = sock
        self._stop_event.clear()
        self._log(f"[UDP Server] Listening on {self.host}:{self.bound_port}")

    def _send_to(self, data: bytes, addr: tuple[str, int]) -> None:
        if self._sock is None:
            return
        try:
            self._sock.sendto(data, addr)
        except OSError:
            pass

    def _broadcast(self, data: bytes, exclude: tuple[str, int] | None = None) -> None:
        for client_addr in list(self._clients.keys()):
            if client_addr != exclude:
                self._send_to(data, client_addr)

    def serve_forever(self) -> None:
        """Receive and process incoming UDP datagrams until stop() is called."""
        if self._sock is None:
            self.start()
        assert self._sock is not None

        try:
            while not self._stop_event.is_set():
                try:
                    raw, addr = self._sock.recvfrom(MAX_UDP_BUFFER)
                except socket.timeout:
                    continue
                except OSError:
                    break

                msg = decode_message(raw)
                if msg is None:
                    continue

                if msg.msg_type == "BENCH_START":
                    self._clients.pop(addr, None)
                    session = self._bench_sessions.setdefault(addr, BenchSession())
                    scenario, expected_count, size, mode = parse_bench_start_payload(
                        msg.payload
                    )
                    session.start(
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
                    self._send_to(ack, addr)
                    continue

                if msg.msg_type == "BENCH_END":
                    session = self._bench_sessions.setdefault(addr, BenchSession())
                    report, is_first_finish = session.finish()
                    resp = encode_message(
                        "BENCH_REPORT",
                        msg.seq,
                        "server",
                        report,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._send_to(resp, addr)
                    if is_first_finish:
                        self._log(
                            f"[UDP Bench] {addr[0]}:{addr[1]} scenario={session.scenario} -> {report}"
                        )
                    continue

                session = self._bench_sessions.get(addr)
                if session is not None and session.active and msg.msg_type == "MSG":
                    session.record_message(msg)
                    if self.verbose:
                        self._log(
                            f"[UDP Bench MSG] seq={msg.seq} bytes={msg.raw_size} "
                            f"crc_ok={msg.crc_valid}"
                        )
                    if session.mode == "rtt":
                        ack_payload = "OK" if msg.crc_valid else "CRC_ERR"
                        ack = encode_message(
                            "ACK",
                            msg.seq,
                            "server",
                            ack_payload,
                            timestamp_ns=msg.timestamp_ns,
                        )
                        self._send_to(ack, addr)
                    continue

                if msg.msg_type == "JOIN":
                    self._clients[addr] = msg.sender
                    self._log(f"[UDP Chat] {msg.sender} ({addr[0]}:{addr[1]}) joined")
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        "OK",
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._send_to(ack, addr)
                    notice = encode_message(
                        "SYSTEM", 0, "server", f"{msg.sender} joined the chat"
                    )
                    self._broadcast(notice, exclude=addr)
                    continue

                if msg.msg_type == "MSG":
                    if addr not in self._clients:
                        self._clients[addr] = msg.sender
                    ack_payload = "OK" if msg.crc_valid else "CRC_ERR"
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        ack_payload,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._send_to(ack, addr)
                    self._log(
                        f"[UDP Chat] [{msg.sender}#{msg.seq}] ({msg.raw_size}B, "
                        f"crc={'OK' if msg.crc_valid else 'ERR'}): {msg.payload}"
                    )
                    relay = encode_message(
                        "MSG",
                        msg.seq,
                        msg.sender,
                        msg.payload,
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._broadcast(relay, exclude=addr)
                    continue

                if msg.msg_type == "LEAVE":
                    user = self._clients.pop(addr, msg.sender)
                    ack = encode_message(
                        "ACK",
                        msg.seq,
                        "server",
                        "OK",
                        timestamp_ns=msg.timestamp_ns,
                    )
                    self._send_to(ack, addr)
                    self._log(f"[UDP Chat] {user} ({addr[0]}:{addr[1]}) left")
                    notice = encode_message(
                        "SYSTEM", 0, "server", f"{user} left the chat"
                    )
                    self._broadcast(notice, exclude=addr)
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop receiving and close the UDP socket."""
        self._stop_event.set()
        sock = self._sock
        self._sock = None
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="UDP Chat & Benchmark Server")
    parser.add_argument("--host", default="0.0.0.0", help="Bind IP address (default: 0.0.0.0)")
    parser.add_argument(
        "--port", type=int, default=DEFAULT_UDP_PORT, help=f"Bind port (default: {DEFAULT_UDP_PORT})"
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Print every benchmark message received",
    )
    return parser


def main() -> None:
    args = build_arg_parser().parse_args()
    server = UDPChatServer(
        host=args.host,
        port=args.port,
        verbose=args.verbose,
    )
    try:
        server.start()
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[UDP Server] Shutting down...")
        server.stop()


if __name__ == "__main__":
    main()
