"""Unit and end-to-end integration tests for the TCP & UDP Chat/Benchmark suite."""

from __future__ import annotations

import csv
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = PROJECT_ROOT / "src"
ANALYSIS_SCRIPT = PROJECT_ROOT / "analysis" / "plot_results.py"

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from protocol import (  # noqa: E402
    MAX_UDP_BUFFER,
    TCPStreamReader,
    decode_message,
    encode_message,
    header_overhead_pct,
    send_all_tcp,
)
from tcp_client import run_tcp_benchmark  # noqa: E402
from tcp_server import TCPChatServer  # noqa: E402
from udp_client import run_udp_benchmark  # noqa: E402
from udp_server import UDPChatServer  # noqa: E402
from workload import (  # noqa: E402
    BenchSession,
    generate_chat_payload,
    generate_workload,
)


class TestProtocolAndWorkload(unittest.TestCase):
    """Unit tests for protocol framing, escaping, CRC32, and workload generation."""

    def test_roundtrip_escaping_and_pipes(self) -> None:
        payload = "hello | world\nline2\\slash\\nliteral\r\nend"
        raw = encode_message("MSG", 42, "al|ice\n", payload, timestamp_ns=123456789)
        msg = decode_message(raw)
        self.assertIsNotNone(msg)
        assert msg is not None
        self.assertEqual(msg.msg_type, "MSG")
        self.assertEqual(msg.seq, 42)
        self.assertEqual(msg.sender, "al_ice_")
        self.assertEqual(msg.timestamp_ns, 123456789)
        self.assertTrue(msg.crc_valid)
        self.assertEqual(msg.payload, payload)
        self.assertEqual(msg.raw_size, len(raw))

    def test_crc32_detects_corruption(self) -> None:
        raw = bytearray(encode_message("MSG", 1, "alice", "transfer 1000"))
        # Flip one byte inside the payload near the end before '\n'
        raw[-3] = ord("X") if raw[-3] != ord("X") else ord("Y")
        msg = decode_message(bytes(raw))
        self.assertIsNotNone(msg)
        assert msg is not None
        self.assertFalse(msg.crc_valid)

    def test_tcp_stream_reader_fragmented_and_coalesced(self) -> None:
        s_writer, s_reader = socket.socketpair()
        try:
            reader = TCPStreamReader(s_reader)
            m1 = encode_message("MSG", 1, "alice", "first message")
            m2 = encode_message("MSG", 2, "alice", "second message")
            m3 = encode_message("MSG", 3, "bob", "third message")

            # Send 1st message one byte at a time, then 2nd and 3rd coalesced together.
            def writer_fn() -> None:
                for idx in range(len(m1)):
                    s_writer.sendall(m1[idx : idx + 1])
                    time.sleep(0.001)
                s_writer.sendall(m2 + m3)
                s_writer.close()

            t = threading.Thread(target=writer_fn, daemon=True)
            t.start()

            got1 = reader.recv_message(chunk_size=1)
            got2 = reader.recv_message(chunk_size=4096)
            got3 = reader.recv_message(chunk_size=4096)
            eof = reader.recv_message(chunk_size=4096)
            t.join(timeout=2.0)

            self.assertIsNotNone(got1)
            self.assertIsNotNone(got2)
            self.assertIsNotNone(got3)
            self.assertIsNone(eof)
            assert got1 and got2 and got3
            self.assertEqual(got1.payload, "first message")
            self.assertEqual(got2.payload, "second message")
            self.assertEqual(got3.payload, "third message")
        finally:
            s_writer.close()
            s_reader.close()

    def test_deterministic_workload_sizes(self) -> None:
        for size in (64, 512, 2048):
            p1 = generate_chat_payload(1, size)
            p2 = generate_chat_payload(1, size)
            self.assertEqual(p1, p2)
            self.assertEqual(len(p1.encode("utf-8")), size)
        wl = generate_workload(10, 128)
        self.assertEqual(len(wl), 10)
        self.assertEqual([seq for seq, _ in wl], list(range(1, 11)))

    def test_header_overhead_calculation(self) -> None:
        self.assertAlmostEqual(header_overhead_pct(20, 80), 20.0)
        self.assertAlmostEqual(header_overhead_pct(8, 92), 8.0)

    def test_bench_session_idempotency(self) -> None:
        session = BenchSession()
        self.assertTrue(session.start("rtt", 2, 64, "rtt", run_id=999))
        m1 = decode_message(encode_message("MSG", 1, "alice", "a" * 64))
        assert m1 is not None
        session.record_message(m1)
        # Duplicate BENCH_START with same run_id must NOT wipe counters.
        self.assertFalse(session.start("rtt", 2, 64, "rtt", run_id=999))
        self.assertEqual(session.received, 1)
        report1, first1 = session.finish()
        report2, first2 = session.finish()
        self.assertTrue(first1)
        self.assertFalse(first2)
        self.assertEqual(report1, report2)


class TestChatAndBenchmarkEndToEnd(unittest.TestCase):
    """Integration tests over real loopback TCP & UDP sockets on ephemeral ports."""

    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.csv_path = Path(self.tmpdir.name) / "results.csv"
        self.table_path = Path(self.tmpdir.name) / "summary.md"

        self.tcp_server = TCPChatServer(host="127.0.0.1", port=0, quiet=True)
        self.tcp_server.start()
        self.tcp_thread = threading.Thread(
            target=self.tcp_server.serve_forever, daemon=True
        )
        self.tcp_thread.start()

        self.udp_server = UDPChatServer(host="127.0.0.1", port=0, quiet=True)
        self.udp_server.start()
        self.udp_thread = threading.Thread(
            target=self.udp_server.serve_forever, daemon=True
        )
        self.udp_thread.start()

    def tearDown(self) -> None:
        self.tcp_server.stop()
        self.udp_server.stop()
        self.tcp_thread.join(timeout=2.0)
        self.udp_thread.join(timeout=2.0)
        self.tmpdir.cleanup()

    def test_tcp_interactive_chat_multiclient(self) -> None:
        c1 = socket.create_connection(("127.0.0.1", self.tcp_server.bound_port), timeout=2.0)
        c2 = socket.create_connection(("127.0.0.1", self.tcp_server.bound_port), timeout=2.0)
        try:
            r1 = TCPStreamReader(c1)
            r2 = TCPStreamReader(c2)

            send_all_tcp(c1, encode_message("JOIN", 0, "alice", "hi"))
            ack1 = r1.recv_message()
            self.assertIsNotNone(ack1)
            assert ack1
            self.assertEqual(ack1.msg_type, "ACK")

            send_all_tcp(c2, encode_message("JOIN", 0, "bob", "hi"))
            ack2 = r2.recv_message()
            self.assertIsNotNone(ack2)
            assert ack2
            self.assertEqual(ack2.msg_type, "ACK")

            # Alice should receive Bob's SYSTEM join broadcast
            sys_msg = r1.recv_message()
            self.assertIsNotNone(sys_msg)
            assert sys_msg
            self.assertEqual(sys_msg.msg_type, "SYSTEM")
            self.assertIn("bob", sys_msg.payload)

            # Alice sends chat MSG; Alice gets ACK, Bob receives relayed MSG
            send_all_tcp(c1, encode_message("MSG", 1, "alice", "Halo Bob!"))
            msg_ack = r1.recv_message()
            self.assertIsNotNone(msg_ack)
            assert msg_ack
            self.assertEqual(msg_ack.msg_type, "ACK")
            self.assertEqual(msg_ack.seq, 1)

            relayed = r2.recv_message()
            while relayed is not None and relayed.msg_type == "SYSTEM":
                relayed = r2.recv_message()
            self.assertIsNotNone(relayed)
            assert relayed
            self.assertEqual(relayed.msg_type, "MSG")
            self.assertEqual(relayed.sender, "alice")
            self.assertEqual(relayed.payload, "Halo Bob!")
            self.assertTrue(relayed.crc_valid)

            send_all_tcp(c1, encode_message("LEAVE", 2, "alice", "bye"))
            leave_ack = r1.recv_message()
            self.assertIsNotNone(leave_ack)
            assert leave_ack
            self.assertEqual(leave_ack.msg_type, "ACK")
        finally:
            c1.close()
            c2.close()

    def test_udp_interactive_chat_multiclient(self) -> None:
        c1 = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        c2 = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        c1.settimeout(2.0)
        c2.settimeout(2.0)
        c1.bind(("127.0.0.1", 0))
        c2.bind(("127.0.0.1", 0))
        target = ("127.0.0.1", self.udp_server.bound_port)

        try:
            c1.sendto(encode_message("JOIN", 0, "alice", "hi"), target)
            ack1 = decode_message(c1.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(ack1)
            assert ack1
            self.assertEqual(ack1.msg_type, "ACK")

            c2.sendto(encode_message("JOIN", 0, "bob", "hi"), target)
            ack2 = decode_message(c2.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(ack2)
            assert ack2
            self.assertEqual(ack2.msg_type, "ACK")

            sys_msg = decode_message(c1.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(sys_msg)
            assert sys_msg
            self.assertEqual(sys_msg.msg_type, "SYSTEM")
            self.assertIn("bob", sys_msg.payload)

            c1.sendto(encode_message("MSG", 1, "alice", "Halo UDP Bob!"), target)
            msg_ack = decode_message(c1.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(msg_ack)
            assert msg_ack
            self.assertEqual(msg_ack.msg_type, "ACK")
            self.assertEqual(msg_ack.seq, 1)

            relayed = decode_message(c2.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(relayed)
            assert relayed
            self.assertEqual(relayed.msg_type, "MSG")
            self.assertEqual(relayed.sender, "alice")
            self.assertEqual(relayed.payload, "Halo UDP Bob!")
            self.assertTrue(relayed.crc_valid)

            c1.sendto(encode_message("LEAVE", 2, "alice", "bye"), target)
            leave_ack = decode_message(c1.recvfrom(MAX_UDP_BUFFER)[0])
            self.assertIsNotNone(leave_ack)
            assert leave_ack
            self.assertEqual(leave_ack.msg_type, "ACK")
        finally:
            c1.close()
            c2.close()

    def test_benchmarks_and_table_generation(self) -> None:
        scenarios = [
            ("rtt", 20, 64),
            ("burst-small", 50, 64),
            ("burst-large", 20, 2048),
        ]
        for scen, cnt, sz in scenarios:
            tcp_rows = run_tcp_benchmark(
                host="127.0.0.1",
                port=self.tcp_server.bound_port,
                user="tester",
                scenario=scen,
                count=cnt,
                size=sz,
                interval=0.0,
                timeout=2.0,
                label="test",
                out_csv=str(self.csv_path),
                quiet=True,
            )
            self.assertEqual(len(tcp_rows), 1)
            t_row = tcp_rows[0]
            self.assertEqual(t_row["protocol"], "TCP")
            self.assertEqual(t_row["server_unique"], cnt)
            self.assertEqual(t_row["server_corrupt"], 0)
            self.assertEqual(t_row["lost_count"], 0)
            self.assertGreater(t_row["throughput_kbps"], 0.0)
            if scen == "rtt":
                self.assertEqual(t_row["acked_count"], cnt)
                self.assertGreater(t_row["rtt_avg_ms"], 0.0)

            udp_rows = run_udp_benchmark(
                host="127.0.0.1",
                port=self.udp_server.bound_port,
                user="tester",
                scenario=scen,
                count=cnt,
                size=sz,
                interval=0.0,
                timeout=0.5,
                label="test",
                out_csv=str(self.csv_path),
                quiet=True,
            )
            self.assertEqual(len(udp_rows), 1)
            u_row = udp_rows[0]
            self.assertEqual(u_row["protocol"], "UDP")
            self.assertEqual(u_row["server_unique"], cnt)
            self.assertEqual(u_row["server_corrupt"], 0)
            self.assertGreater(u_row["throughput_kbps"], 0.0)
            if scen == "burst-large":
                # Confirm 2048B payload + framing header arrived intact without truncation
                self.assertGreaterEqual(u_row["app_msg_bytes"], 2048)
            if scen == "rtt":
                self.assertEqual(u_row["acked_count"], cnt)
                self.assertGreater(u_row["rtt_avg_ms"], 0.0)

        with self.csv_path.open("r", newline="", encoding="utf-8") as fh:
            rows_in_csv = list(csv.DictReader(fh))
        self.assertEqual(len(rows_in_csv), 6)

        proc = subprocess.run(
            [
                sys.executable,
                str(ANALYSIS_SCRIPT),
                "--input",
                str(self.csv_path),
                "--table-out",
                str(self.table_path),
                "--table-only",
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertTrue(self.table_path.exists())
        md = self.table_path.read_text(encoding="utf-8")
        self.assertIn("| TCP |", md)
        self.assertIn("| UDP |", md)
        self.assertIn("burst-large", md)


if __name__ == "__main__":
    unittest.main()
