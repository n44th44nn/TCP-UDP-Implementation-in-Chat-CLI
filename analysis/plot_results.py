"""Generate Chapter IV Markdown comparison tables and matplotlib charts from benchmark CSV."""

from __future__ import annotations

import argparse
import csv
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

SCENARIO_ORDER = {
    "rtt": 0,
    "burst-small": 1,
    "burst-medium": 2,
    "burst-large": 3,
    "loss": 4,
    "loss-burst": 5,
}

NUMERIC_AVG_FIELDS = [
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


def load_csv_rows(csv_path: Path) -> list[dict[str, str]]:
    """Load raw rows from results CSV."""
    with csv_path.open("r", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _to_float(val: str | None) -> float:
    if val is None or val == "":
        return 0.0
    try:
        return float(val)
    except ValueError:
        return 0.0


def aggregate_rows(raw_rows: list[dict[str, str]]) -> list[dict[str, Any]]:
    """Aggregate benchmark rows by (scenario, label, protocol), averaging repeated runs."""
    grouped: dict[tuple[str, str, str], list[dict[str, str]]] = defaultdict(list)
    for row in raw_rows:
        key = (
            row.get("scenario", "unknown"),
            row.get("label", "normal"),
            row.get("protocol", "").upper(),
        )
        grouped[key].append(row)

    aggregated: list[dict[str, Any]] = []
    for (scenario, label, protocol), items in grouped.items():
        entry: dict[str, Any] = {
            "scenario": scenario,
            "label": label,
            "protocol": protocol,
            "mode": items[-1].get("mode", "rtt"),
            "runs": len(items),
        }
        for col in NUMERIC_AVG_FIELDS:
            entry[col] = statistics.fmean(_to_float(item.get(col)) for item in items)
        sent = entry["sent_count"]
        entry["delivery_pct"] = (
            (entry["server_unique"] / sent) * 100.0 if sent > 0 else 0.0
        )
        aggregated.append(entry)

    aggregated.sort(
        key=lambda r: (
            SCENARIO_ORDER.get(r["scenario"], 99),
            r["scenario"],
            r["label"],
            0 if r["protocol"] == "TCP" else 1,
        )
    )
    return aggregated


def write_summary_table(rows: list[dict[str, Any]], table_path: Path) -> None:
    """Write a GitHub-Markdown comparison table for Chapter IV of the report."""
    table_path.parent.mkdir(parents=True, exist_ok=True)
    headers = [
        "Scenario",
        "Label",
        "Protocol",
        "Runs",
        "Payload (B)",
        "App Frame (B)",
        "Min Hdr (B)",
        "Hdr Overhead (%)",
        "RTT Avg (ms)",
        "RTT Med (ms)",
        "RTT P95 (ms)",
        "Throughput (kbps)",
        "Rate (msg/s)",
        "Delivery (%)",
        "Loss (%)",
        "Out-of-Order",
        "Corrupt",
    ]
    lines = [
        "# Benchmark Performance Comparison (TCP vs UDP)",
        "",
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for r in rows:
        rtt_avg = f"{r['rtt_avg_ms']:.3f}" if r["rtt_avg_ms"] > 0 else "-"
        rtt_med = f"{r['rtt_median_ms']:.3f}" if r["rtt_median_ms"] > 0 else "-"
        rtt_p95 = f"{r['rtt_p95_ms']:.3f}" if r["rtt_p95_ms"] > 0 else "-"
        cols = [
            r["scenario"],
            r["label"],
            r["protocol"],
            str(r["runs"]),
            f"{r['payload_size_bytes']:.0f}",
            f"{r['app_msg_bytes']:.0f}",
            f"{r['min_header_bytes']:.0f}",
            f"{r['header_overhead_pct']:.2f}%",
            rtt_avg,
            rtt_med,
            rtt_p95,
            f"{r['throughput_kbps']:.2f}",
            f"{r['msg_per_sec']:.1f}",
            f"{r['delivery_pct']:.2f}%",
            f"{r['loss_pct']:.2f}%",
            f"{r['server_out_of_order']:.1f}",
            f"{r['server_corrupt']:.1f}",
        ]
        lines.append("| " + " | ".join(cols) + " |")

    lines.append("")
    table_path.write_text("\n".join(lines), encoding="utf-8")


def _pair_lookup(
    rows: list[dict[str, Any]],
) -> tuple[list[tuple[str, str]], dict[tuple[str, str, str], dict[str, Any]]]:
    lookup: dict[tuple[str, str, str], dict[str, Any]] = {}
    pairs_seen: list[tuple[str, str]] = []
    for r in rows:
        pair = (r["scenario"], r["label"])
        if pair not in pairs_seen:
            pairs_seen.append(pair)
        lookup[(r["scenario"], r["label"], r["protocol"])] = r
    return pairs_seen, lookup


def _plot_rtt_comparison(
    rows: list[dict[str, Any]], out_dir: Path, plt: Any
) -> Path | None:
    rtt_rows = [r for r in rows if r["mode"] == "rtt" or r["rtt_avg_ms"] > 0]
    if not rtt_rows:
        return None
    pairs, lookup = _pair_lookup(rtt_rows)
    labels = [f"{s}\n({lbl})" for s, lbl in pairs]
    x = list(range(len(pairs)))
    width = 0.25

    tcp_avg = [lookup.get((s, l, "TCP"), {}).get("rtt_avg_ms", 0.0) for s, l in pairs]
    udp_avg = [lookup.get((s, l, "UDP"), {}).get("rtt_avg_ms", 0.0) for s, l in pairs]
    tcp_p95 = [lookup.get((s, l, "TCP"), {}).get("rtt_p95_ms", 0.0) for s, l in pairs]
    udp_p95 = [lookup.get((s, l, "UDP"), {}).get("rtt_p95_ms", 0.0) for s, l in pairs]

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.8), sharey=False)
    for ax, tcp_vals, udp_vals, subtitle in [
        (axes[0], tcp_avg, udp_avg, "Average RTT (ms)"),
        (axes[1], tcp_p95, udp_p95, "95th Percentile RTT (ms)"),
    ]:
        b1 = ax.bar([i - width / 2 for i in x], tcp_vals, width, label="TCP (SOCK_STREAM)", color="#2563eb")
        b2 = ax.bar([i + width / 2 for i in x], udp_vals, width, label="UDP (SOCK_DGRAM)", color="#f97316")
        ax.set_xticks(x)
        ax.set_xticklabels(labels, fontsize=9)
        ax.set_ylabel("Latency / RTT (ms)")
        ax.set_title(subtitle)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend(fontsize=8)
        for bars in (b1, b2):
            for bar in bars:
                h = bar.get_height()
                if h > 0:
                    ax.annotate(
                        f"{h:.2f}",
                        xy=(bar.get_x() + bar.get_width() / 2, h),
                        xytext=(0, 3),
                        textcoords="offset points",
                        ha="center",
                        va="bottom",
                        fontsize=8,
                    )

    fig.suptitle("TCP vs UDP Round-Trip Time (RTT) Comparison", fontsize=12, fontweight="bold")
    fig.tight_layout()
    out_path = out_dir / "01_rtt_comparison.png"
    fig.savefig(out_path, dpi=300)
    plt.close(fig)
    return out_path


def _plot_throughput_comparison(
    rows: list[dict[str, Any]], out_dir: Path, plt: Any
) -> Path | None:
    if not rows:
        return None
    pairs, lookup = _pair_lookup(rows)
    labels = [f"{s}\n({lbl})" for s, lbl in pairs]
    x = list(range(len(pairs)))
    width = 0.36

    tcp_tp = [lookup.get((s, l, "TCP"), {}).get("throughput_kbps", 0.0) for s, l in pairs]
    udp_tp = [lookup.get((s, l, "UDP"), {}).get("throughput_kbps", 0.0) for s, l in pairs]

    fig, ax = plt.subplots(figsize=(10, 5))
    b1 = ax.bar([i - width / 2 for i in x], tcp_tp, width, label="TCP (SOCK_STREAM)", color="#2563eb")
    b2 = ax.bar([i + width / 2 for i in x], udp_tp, width, label="UDP (SOCK_DGRAM)", color="#f97316")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=9)
    ax.set_ylabel("Effective Application Throughput (kbps)")
    ax.set_title("TCP vs UDP Effective Throughput by Scenario", fontsize=12, fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()

    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            if h > 0:
                ax.annotate(
                    f"{h:.1f}",
                    xy=(bar.get_x() + bar.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=8,
                )

    fig.tight_layout()
    out_path = out_dir / "02_throughput_comparison.png"
    fig.savefig(out_path, dpi=300)
    plt.close(fig)
    return out_path


def _plot_header_overhead(
    rows: list[dict[str, Any]], out_dir: Path, plt: Any
) -> Path | None:
    base_sizes = {64, 128, 512, 2048}
    for r in rows:
        sz = int(round(r["payload_size_bytes"]))
        if sz > 0:
            base_sizes.add(sz)
    sizes = sorted(base_sizes)

    def pct(hdr: int, payload: int) -> float:
        return (hdr / (hdr + payload)) * 100.0

    tcp20 = [pct(20, s) for s in sizes]
    tcp32 = [pct(32, s) for s in sizes]
    udp8 = [pct(8, s) for s in sizes]

    x = list(range(len(sizes)))
    width = 0.25

    fig, ax = plt.subplots(figsize=(9.5, 5))
    b1 = ax.bar([i - width for i in x], tcp20, width, label="TCP Min Header (20 B)", color="#2563eb")
    b2 = ax.bar(x, tcp32, width, label="TCP + Timestamp Option (32 B)", color="#1d4ed8", alpha=0.75)
    b3 = ax.bar([i + width for i in x], udp8, width, label="UDP Header (8 B)", color="#f97316")

    ax.set_xticks(x)
    ax.set_xticklabels([f"{s} B" for s in sizes], fontsize=9)
    ax.set_xlabel("Chat Payload Size (bytes)")
    ax.set_ylabel("Transport Header Overhead (%)")
    ax.set_title("Transport Header Overhead vs Chat Payload Size (TCP vs UDP)", fontsize=12, fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.4)
    ax.legend()

    for bars in (b1, b2, b3):
        for bar in bars:
            h = bar.get_height()
            ax.annotate(
                f"{h:.1f}%",
                xy=(bar.get_x() + bar.get_width() / 2, h),
                xytext=(0, 3),
                textcoords="offset points",
                ha="center",
                va="bottom",
                fontsize=7.5,
            )

    fig.tight_layout()
    out_path = out_dir / "03_header_overhead.png"
    fig.savefig(out_path, dpi=300)
    plt.close(fig)
    return out_path


def _plot_reliability_integrity(
    rows: list[dict[str, Any]], out_dir: Path, plt: Any
) -> Path | None:
    if not rows:
        return None
    pairs, lookup = _pair_lookup(rows)
    labels = [f"{s}\n({lbl})" for s, lbl in pairs]
    x = list(range(len(pairs)))
    width = 0.36

    tcp_deliv = [lookup.get((s, l, "TCP"), {}).get("delivery_pct", 0.0) for s, l in pairs]
    udp_deliv = [lookup.get((s, l, "UDP"), {}).get("delivery_pct", 0.0) for s, l in pairs]
    tcp_loss = [lookup.get((s, l, "TCP"), {}).get("loss_pct", 0.0) for s, l in pairs]
    udp_loss = [lookup.get((s, l, "UDP"), {}).get("loss_pct", 0.0) for s, l in pairs]

    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.8))
    for ax, tcp_v, udp_v, subtitle, ylim in [
        (axes[0], tcp_deliv, udp_deliv, "Message Delivery Rate (%)", (0, 112)),
        (axes[1], tcp_loss, udp_loss, "Packet Loss Rate (%)", None),
    ]:
        b1 = ax.bar([i - width / 2 for i in x], tcp_v, width, label="TCP (SOCK_STREAM)", color="#2563eb")
        b2 = ax.bar([i + width / 2 for i in x], udp_v, width, label="UDP (SOCK_DGRAM)", color="#f97316")
        ax.set_xticks(x)
        ax.set_xticklabels(labels, fontsize=8.5)
        ax.set_ylabel("Percentage (%)")
        ax.set_title(subtitle)
        if ylim is not None:
            ax.set_ylim(*ylim)
        ax.grid(axis="y", linestyle="--", alpha=0.4)
        ax.legend(fontsize=8)
        for bars in (b1, b2):
            for bar in bars:
                h = bar.get_height()
                ax.annotate(
                    f"{h:.1f}%",
                    xy=(bar.get_x() + bar.get_width() / 2, h),
                    xytext=(0, 3),
                    textcoords="offset points",
                    ha="center",
                    va="bottom",
                    fontsize=7.5,
                )

    fig.suptitle("TCP vs UDP Reliability & Packet Loss Comparison", fontsize=12, fontweight="bold")
    fig.tight_layout()
    out_path = out_dir / "04_reliability_integrity.png"
    fig.savefig(out_path, dpi=300)
    plt.close(fig)
    return out_path


def generate_charts(rows: list[dict[str, Any]], out_dir: Path) -> list[Path]:
    """Generate PNG charts using matplotlib (lazily imported)."""
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []
    for builder in (
        _plot_rtt_comparison,
        _plot_throughput_comparison,
        _plot_header_overhead,
        _plot_reliability_integrity,
    ):
        path = builder(rows, out_dir, plt)
        if path is not None:
            generated.append(path)
    return generated


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generate Markdown comparison table and PNG charts from benchmark CSV."
    )
    parser.add_argument(
        "--input",
        default="analysis/results.csv",
        help="Input benchmark CSV path (default: analysis/results.csv)",
    )
    parser.add_argument(
        "--out-dir",
        default="analysis/charts",
        help="Output directory for PNG charts (default: analysis/charts)",
    )
    parser.add_argument(
        "--table-out",
        default="analysis/summary_table.md",
        help="Output Markdown summary table path (default: analysis/summary_table.md)",
    )
    parser.add_argument(
        "--table-only",
        action="store_true",
        help="Only generate the Markdown summary table without importing matplotlib",
    )
    return parser


def main() -> int:
    args = build_arg_parser().parse_args()
    input_path = Path(args.input)
    if not input_path.exists():
        print(f"Error: Input CSV not found: {input_path}", file=sys.stderr)
        return 1

    raw_rows = load_csv_rows(input_path)
    if not raw_rows:
        print(f"Error: Input CSV is empty: {input_path}", file=sys.stderr)
        return 1

    aggregated = aggregate_rows(raw_rows)
    table_path = Path(args.table_out)
    write_summary_table(aggregated, table_path)
    print(f"Saved Markdown summary table: {table_path}")

    if args.table_only:
        return 0

    try:
        charts = generate_charts(aggregated, Path(args.out_dir))
    except ImportError:
        print(
            "\nNote: 'matplotlib' is not installed in the active Python environment.\n"
            "Summary table was generated successfully. To also generate PNG charts, run:\n"
            "  python3 -m venv .venv\n"
            "  source .venv/bin/activate\n"
            "  pip install -r analysis/requirements.txt\n"
            "  python3 analysis/plot_results.py",
            file=sys.stderr,
        )
        return 0

    for chart_path in charts:
        print(f"Saved chart: {chart_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
