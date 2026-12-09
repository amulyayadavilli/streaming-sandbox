"""
Backpressure sandbox: producer -> queue -> consumer.

Rates are messages per second (discrete time steps of 0.1s by default).
Capacity is max queue depth. Policy when full: block | reject | unbounded.

--metrics off|on : without metrics (default) vs lean histogram on each consume
(Part 2 flavour — fixed le buckets, series count stays flat with QPS).
"""

from __future__ import annotations

import argparse
import time
from collections import deque
from dataclasses import dataclass, field


# Seconds — same spirit as Part 2 DB sink example (+Inf is implicit)
LE_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)


@dataclass
class Stats:
    produced: int = 0
    consumed: int = 0
    blocked: int = 0
    rejected: int = 0
    max_depth: int = 0


@dataclass
class Histogram:
    """Cumulative le buckets + sum/count (Prometheus-style lean timer)."""

    le: tuple[float, ...] = LE_BUCKETS
    counts: list[int] = field(default_factory=list)
    inf_count: int = 0
    obs_sum: float = 0.0
    obs_count: int = 0

    def __post_init__(self) -> None:
        if not self.counts:
            self.counts = [0] * len(self.le)

    def observe(self, seconds: float) -> None:
        self.obs_sum += seconds
        self.obs_count += 1
        self.inf_count += 1
        for i, bound in enumerate(self.le):
            if seconds <= bound:
                self.counts[i] += 1

    def series_estimate(self) -> int:
        # one series per le + +Inf + _sum + _count  (labels fixed: stage=sink)
        return len(self.le) + 1 + 2


def _fake_latency_seconds(msg_id: int, consumer_rate: float) -> float:
    """Synthetic stage latency around 1/C with light variation (not wall sleep)."""
    base = 1.0 / max(consumer_rate, 0.1)
    # cheap deterministic wobble — no RNG dependency
    wobble = 0.5 + (msg_id % 10) / 10.0
    return base * wobble


def write_footprint_svg(
    path: str,
    none_n: int,
    counter_n: int,
    gauge_n: int,
    histogram_n: int,
    per_event_n: int,
) -> None:
    """Bar chart of series/points by metric type (no matplotlib needed)."""
    rows = [
        ("none", none_n, "#9CA3AF"),
        ("counter", counter_n, "#2563EB"),
        ("gauge", gauge_n, "#16A34A"),
        ("histogram", histogram_n, "#D97706"),
        ("per-event", per_event_n, "#DC2626"),
    ]
    max_v = max(v for _, v, _ in rows) or 1
    width, height = 720, 320
    margin_l, margin_b, margin_t = 100, 50, 40
    chart_w = width - margin_l - 40
    chart_h = height - margin_t - margin_b
    bar_gap = 16
    bar_w = (chart_w - bar_gap * (len(rows) - 1)) / len(rows)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="#F9FAFB"/>',
        '<text x="360" y="28" text-anchor="middle" font-family="Segoe UI, sans-serif" '
        'font-size="16" font-weight="600" fill="#111827">'
        "Exported series / scrape points by metric type (1 pod)</text>",
        f'<text x="20" y="{margin_t + chart_h / 2}" text-anchor="middle" '
        f'transform="rotate(-90 20 {margin_t + chart_h / 2})" '
        'font-family="Segoe UI, sans-serif" font-size="12" fill="#4B5563">'
        "series (≈ points per scrape)</text>",
    ]
    for i, (label, val, color) in enumerate(rows):
        x = margin_l + i * (bar_w + bar_gap)
        h = (val / max_v) * (chart_h - 8)
        y = margin_t + chart_h - h
        parts.append(
            f'<rect x="{x:.1f}" y="{y:.1f}" width="{bar_w:.1f}" height="{h:.1f}" '
            f'fill="{color}" rx="4"/>'
        )
        parts.append(
            f'<text x="{x + bar_w / 2:.1f}" y="{y - 6:.1f}" text-anchor="middle" '
            f'font-family="Segoe UI, sans-serif" font-size="13" font-weight="600" '
            f'fill="#111827">{val}</text>'
        )
        parts.append(
            f'<text x="{x + bar_w / 2:.1f}" y="{height - 18}" text-anchor="middle" '
            f'font-family="Segoe UI, sans-serif" font-size="12" fill="#374151">{label}</text>'
        )
    parts.append(
        f'<text x="360" y="{height - 4}" text-anchor="middle" '
        'font-family="Segoe UI, sans-serif" font-size="11" fill="#6B7280">'
        "Histogram stays flat with QPS; per-event grows with consumes</text>"
    )
    parts.append("</svg>")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(parts))


def print_export_footprint(consumed: int, hist: Histogram | None, svg_path: str | None) -> None:
    """
    How many time series (≈ scrape points per target) each metric *type* exports
    for one consumer process, one scrape, fixed labels like stage=sink.
    """
    buckets = len(LE_BUCKETS)
    histogram_series = buckets + 1 + 2  # le… + Inf + sum + count
    per_event = consumed  # one series (or sample stream) per message — grows with QPS

    print()
    print("--- export footprint (1 pod, 1 scrape, tiny labels) ---")
    print("Prometheus-style: each *time series* is one point per scrape.")
    print(f"{'metric type':<18} {'series/points':>14}  {'grows with QPS?':<16}  notes")
    print(f"{'-'*18} {'-'*14}  {'-'*16}  {'-'*40}")
    print(f"{'none (metrics off)':<18} {0:14d}  {'n/a':<16}  no timers exported")
    print(f"{'counter':<18} {1:14d}  {'no':<16}  e.g. records_out_total")
    print(f"{'gauge':<18} {1:14d}  {'no':<16}  e.g. last_latency_seconds")
    print(
        f"{'histogram':<18} {histogram_series:14d}  {'no':<16}  "
        f"{buckets}×le + +Inf + _sum + _count"
    )
    print(
        f"{'per-event / fat':<18} {per_event:14d}  {'yes':<16}  "
        f"one series or export per consume (here consumed={consumed})"
    )
    print()
    print(
        f"Same run: histogram stays at {histogram_series} series; "
        f"per-event would track consumed ({per_event}) and climb if C or runtime grows."
    )
    if hist is not None:
        print(
            f"This process actually used lean histogram observes={hist.obs_count}, "
            f"series_estimate={hist.series_estimate()}."
        )
    if svg_path:
        write_footprint_svg(svg_path, 0, 1, 1, histogram_series, per_event)
        print(f"wrote chart: {svg_path}")


def simulate(
    producer_rate: float,
    consumer_rate: float,
    capacity: int,
    seconds: float,
    policy: str,
    spike_until: float | None,
    metrics: str,
    footprint_compare: bool = False,
    dt: float = 0.1,
) -> None:
    if policy not in {"block", "reject", "unbounded"}:
        raise SystemExit("policy must be block, reject, or unbounded")
    if metrics not in {"off", "on"}:
        raise SystemExit("metrics must be off or on")
    if policy == "unbounded":
        capacity = 10**18
    elif capacity <= 0:
        raise SystemExit("capacity must be > 0 unless policy=unbounded")

    q: deque[int] = deque()
    stats = Stats()
    hist = Histogram() if metrics == "on" else None
    t = 0.0
    msg_id = 0
    prod_credit = 0.0
    cons_credit = 0.0
    wall0 = time.perf_counter()

    print(
        f"P={producer_rate}/s  C={consumer_rate}/s  capacity="
        f"{'unbounded' if policy == 'unbounded' else capacity}  policy={policy}  "
        f"metrics={metrics}"
    )
    if metrics == "on":
        print(
            f"metrics pack: lean histogram  le={list(LE_BUCKETS)}+Inf  "
            f"series≈{Histogram().series_estimate()} (fixed; does not grow with QPS)"
        )
    if spike_until is not None:
        print(f"spike: producer runs at P until t={spike_until}s, then P/4")
    print()
    print(f"{'t':>6}  {'depth':>8}  {'produced':>8}  {'consumed':>8}  {'blocked':>8}  {'rejected':>8}")

    while t <= seconds + 1e-9:
        p = producer_rate
        if spike_until is not None and t >= spike_until:
            p = producer_rate / 4.0

        prod_credit += p * dt
        cons_credit += consumer_rate * dt

        while prod_credit >= 1.0:
            if len(q) >= capacity:
                if policy == "block":
                    stats.blocked += 1
                    break
                if policy == "reject":
                    stats.rejected += 1
                    prod_credit -= 1.0
                    continue
            msg_id += 1
            q.append(msg_id)
            stats.produced += 1
            prod_credit -= 1.0

        while cons_credit >= 1.0 and q:
            mid = q.popleft()
            stats.consumed += 1
            cons_credit -= 1.0
            if hist is not None:
                # hot-path observe (lean): increment bucket counters only
                hist.observe(_fake_latency_seconds(mid, consumer_rate))
        if not q:
            cons_credit = min(cons_credit, 1.0)

        depth = len(q)
        stats.max_depth = max(stats.max_depth, depth)

        if abs(t * 10 - round(t * 10)) < 1e-6 or t == 0:
            if int(t * 10) % 5 == 0:
                print(
                    f"{t:6.1f}  {depth:8d}  {stats.produced:8d}  {stats.consumed:8d}  "
                    f"{stats.blocked:8d}  {stats.rejected:8d}"
                )

        t += dt

    wall = time.perf_counter() - wall0

    print()
    print("--- summary ---")
    print(f"produced={stats.produced}  consumed={stats.consumed}  final_depth={len(q)}")
    print(f"max_depth={stats.max_depth}  blocked={stats.blocked}  rejected={stats.rejected}")
    print(f"wall_seconds={wall:.4f}  metrics={metrics}")
    steady_debt = producer_rate - consumer_rate
    if spike_until is None and steady_debt > 0 and policy == "unbounded":
        print(f"expected depth growth ≈ {steady_debt:.1f} msg/s  → ~{steady_debt * seconds:.0f} over {seconds}s")
    if policy == "block" and stats.blocked:
        print("backpressure engaged: producer blocked when queue was full")
    if policy == "reject" and stats.rejected:
        print("shedding engaged: producer offers rejected when queue was full")

    if hist is not None and hist.obs_count:
        print()
        print("--- metrics (lean histogram) ---")
        print(f"observes={hist.obs_count}  sum_seconds={hist.obs_sum:.4f}")
        # counts[i] = observes with latency ≤ le[i] (cumulative)
        target = 0.95 * hist.obs_count
        p95 = float("inf")
        for bound, c in zip(hist.le, hist.counts):
            if c >= target:
                p95 = bound
                break
        print(f"approx_p95_seconds≤{p95}  (from le ceilings; coarse)")
        print(f"series_estimate={hist.series_estimate()}  (buckets+Inf+_sum+_count; flat with QPS)")
        print("le bucket counts (cumulative: count = observes with latency ≤ le):")
        for bound, c in zip(hist.le, hist.counts):
            print(f"  le={bound:g}  count={c}")
        print(f"  le=+Inf  count={hist.inf_count}")

    if footprint_compare:
        from pathlib import Path

        # cwd/figures so Docker can mount -v "$PWD/figures:/app/figures"
        fig_dir = Path.cwd() / "figures"
        fig_dir.mkdir(parents=True, exist_ok=True)
        svg = fig_dir / "export-footprint.svg"
        print_export_footprint(stats.consumed, hist, str(svg))


def main() -> None:
    ap = argparse.ArgumentParser(description="Backpressure queue sandbox")
    ap.add_argument("--producer-rate", type=float, default=12.0, help="messages/sec offered")
    ap.add_argument("--consumer-rate", type=float, default=4.0, help="messages/sec completed")
    ap.add_argument("--capacity", type=int, default=20, help="max queue depth (0 only with unbounded)")
    ap.add_argument("--seconds", type=float, default=15.0)
    ap.add_argument("--policy", choices=["block", "reject", "unbounded"], default="block")
    ap.add_argument(
        "--spike-until",
        type=float,
        default=None,
        help="if set, after this many seconds producer rate becomes P/4",
    )
    ap.add_argument(
        "--metrics",
        choices=["off", "on", "compare"],
        default="off",
        help="off = no timers; on = lean histogram; compare = print series/points by metric type",
    )
    args = ap.parse_args()
    # compare runs a short sim with histogram so "per_event" has a real consume count
    metrics_mode = "on" if args.metrics == "compare" else args.metrics
    simulate(
        producer_rate=args.producer_rate,
        consumer_rate=args.consumer_rate,
        capacity=args.capacity,
        seconds=args.seconds,
        policy=args.policy,
        spike_until=args.spike_until,
        metrics=metrics_mode,
        footprint_compare=args.metrics == "compare",
    )


if __name__ == "__main__":
    main()
