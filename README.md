# Python CLI Chat Application (TCP vs UDP)

Dual-mode Application Layer Chat & Benchmark suite built with Python's standard library (`socket`, `threading`, `zlib`, `csv`) to compare **TCP (`SOCK_STREAM`)** and **UDP (`SOCK_DGRAM`)** under identical workloads.

---

## 1. Files Inside `src/`

| File | Role |
| :--- | :--- |
| `protocol.py` | Shared Application Layer frame codec (`TYPE|SEQ|SENDER|TIMESTAMP_NS|CRC32|PAYLOAD`), CRC32 integrity check, and newline framing (`TCPStreamReader`) |
| `workload.py` | Deterministic chat payload generator, benchmark scenarios, server session tracker (`BenchSession`), and CSV exporter |
| `tcp_server.py` | Multi-client TCP (`SOCK_STREAM`) chat & benchmark server (default port `5000`) |
| `tcp_client.py` | TCP CLI interactive chat and automated benchmark client |
| `udp_server.py` | Multi-client UDP (`SOCK_DGRAM`) chat & benchmark server (default port `5001`) |
| `udp_client.py` | UDP CLI interactive chat and automated benchmark client |

## 2. Prerequisites

- **Python 3.10+** (standard library only; no `pip install` needed to run `src/`).
- Two laptops/devices on the **same LAN / Wi-Fi subnet** (or one machine using `127.0.0.1` as fallback).
- Open firewall ports **TCP `5000`** and **UDP `5001`** on the Server device if a firewall is active.

## 3. Application Layer Wire Protocol

Both TCP and UDP transmit the exact same UTF-8 message structure:

```text
TYPE|SEQ|SENDER|TIMESTAMP_NS|CRC32|PAYLOAD\n
```

- `TYPE`: `JOIN`, `MSG`, `ACK`, `LEAVE`, `SYSTEM`, `BENCH_START`, `BENCH_END`, `BENCH_REPORT`
- `SEQ`: Monotonic message sequence number (detects drops and out-of-order delivery on UDP)
- `SENDER`: Sender username
- `TIMESTAMP_NS`: Epoch timestamp in nanoseconds
- `CRC32`: 8-char hex checksum over the escaped payload for application-layer integrity verification
- `PAYLOAD`: Chat text (backslash-escaped so `\n` remains the TCP stream delimiter)

---

## 4. Running on 2 Devices over LAN / Wi-Fi (Recommended)

Assume **Device 1 (Server)** has IP `192.168.1.10` (replace with your actual LAN IP).

### A. Start the Servers (on Device 1)

Run TCP and UDP servers in two terminals (binding to `0.0.0.0` listens on all interfaces):

```bash
# Terminal 1 - TCP Server (port 5000)
python3 src/tcp_server.py --host 0.0.0.0 --port 5000

# Terminal 2 - UDP Server (port 5001)
python3 src/udp_server.py --host 0.0.0.0 --port 5001
```

### B. Interactive Chat Mode (on Device 2 — or multiple clients)

```bash
# TCP Interactive Chat
python3 src/tcp_client.py --host 192.168.1.10 --port 5000 --user alice --mode chat

# UDP Interactive Chat
python3 src/udp_client.py --host 192.168.1.10 --port 5001 --user bob --mode chat
```

Chat commands while running:
- Type any text + `Enter` to send a chat message
- `/stats` — show sent count, ACKed count, and RTT summary
- `/quit` — send `LEAVE` and close socket cleanly

### C. Automated Benchmark Mode (on Device 2)

Run the identical workload suite (`rtt`, `burst-small`, `burst-medium`, `burst-large`) against the server:

```bash
# TCP Benchmark (all standard scenarios)
python3 src/tcp_client.py --host 192.168.1.10 --port 5000 --mode benchmark --scenario all --label normal --out analysis/results.csv

# UDP Benchmark (all standard scenarios)
python3 src/udp_client.py --host 192.168.1.10 --port 5001 --mode benchmark --scenario all --label normal --out analysis/results.csv
```

Run a single scenario (e.g., impaired network loss test):

```bash
python3 src/tcp_client.py --host 192.168.1.10 --port 5000 --mode benchmark --scenario loss --label loss_5pct
python3 src/udp_client.py --host 192.168.1.10 --port 5001 --mode benchmark --scenario loss --label loss_5pct
```

Available `--scenario` presets:
- `rtt` — 100 messages, 64 B payload, request-response (measures 3-way handshake, RTT, header overhead)
- `burst-small` — 500 messages, 64 B payload, burst (throughput & TCP coalescing vs UDP datagrams)
- `burst-medium` — 500 messages, 512 B payload, burst
- `burst-large` — 200 messages, 2048 B payload, burst (> 1500 B MTU: TCP segmentation vs UDP/IP fragmentation)
- `loss` — 100 messages, 128 B payload, 10 ms pacing (use with `tc netem` / Clumsy)
- `loss-burst` — 300 messages, 128 B payload, 2 ms pacing (use with `tc netem` / Clumsy)
- `all` — runs `rtt`, `burst-small`, `burst-medium`, `burst-large` sequentially

---

## 5. Running on Localhost (Minimum Standard Fallback)

Replace `192.168.1.10` with `127.0.0.1`:

```bash
python3 src/tcp_server.py --host 127.0.0.1 --port 5000
python3 src/tcp_client.py --host 127.0.0.1 --port 5000 --mode benchmark --scenario all
```

```bash
python3 src/udp_server.py --host 127.0.0.1 --port 5001
python3 src/udp_client.py --host 127.0.0.1 --port 5001 --mode benchmark --scenario all
```

---

## 6. CLI Reference

| Flag | Applies To | Description |
| :--- | :--- | :--- |
| `--host` | All | Server bind IP (`0.0.0.0` on server) or target server IP (`127.0.0.1` default on client) |
| `--port` | All | TCP port (default `5000`) or UDP port (default `5001`) |
| `--user` | Clients | Sender name (default `alice`) |
| `--mode` | Clients | `chat` (default) or `benchmark` |
| `--scenario` | Clients | `rtt`, `burst-small`, `burst-medium`, `burst-large`, `loss`, `loss-burst`, or `all` |
| `--count` | Clients | Override number of messages in scenario |
| `--size` | Clients | Override chat payload size in bytes (minimum 16) |
| `--interval` | Clients | Override sleep interval between messages (seconds) |
| `--timeout` | Clients | Socket/ACK timeout in seconds (TCP default `2.0`, UDP default `0.5`) |
| `--label` | Clients | Tag written to CSV `label` column (e.g., `normal`, `loss_5pct`) |
| `--out` | Clients | CSV output file path (default `analysis/results.csv`) |
| `--nodelay` | TCP Server/Client | Enable `TCP_NODELAY` (disable Nagle's algorithm) |
| `--verbose` | Servers | Print every benchmark `MSG` received |
