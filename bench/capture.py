#!/usr/bin/env python3
"""Capture and compare Flywheel Criterion + latency-load benchmark baselines.

Usage:
  # After running `make bench`, record a fresh baseline snapshot:
  python3 bench/capture.py --write

  # Compare the latest Criterion + latency-load results against the baseline:
  python3 bench/capture.py --compare bench/baseline/latest.json --threshold 15.0
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import platform
import subprocess
import sys
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CRITERION_DIR = REPO_ROOT / "target" / "criterion"
DEFAULT_LATENCY_JSON = REPO_ROOT / "target" / "latency_load.json"
DEFAULT_JSON_OUT = REPO_ROOT / "bench" / "baseline" / "latest.json"
DEFAULT_MD_OUT = REPO_ROOT / "bench" / "baseline" / "summary.md"


def run_cmd(args: list[str]) -> str:
    try:
        out = subprocess.check_output(args, cwd=REPO_ROOT, stderr=subprocess.DEVNULL)
        return out.decode().strip()
    except Exception:
        return "unknown"


def detect_cpu() -> str:
    system = platform.system()
    if system == "Darwin":
        brand = run_cmd(["sysctl", "-n", "machdep.cpu.brand_string"])
        if brand != "unknown":
            return brand
    elif system == "Linux":
        try:
            for line in Path("/proc/cpuinfo").read_text().splitlines():
                if line.lower().startswith("model name"):
                    return line.split(":", 1)[1].strip()
        except Exception:
            pass
    return platform.processor() or platform.machine()


def collect_host_metadata() -> dict[str, Any]:
    return {
        "captured_at_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": run_cmd(["git", "rev-parse", "--short", "HEAD"]),
        "git_branch": run_cmd(["git", "rev-parse", "--abbrev-ref", "HEAD"]),
        "rustc": run_cmd(["rustc", "--version"]),
        "os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "cpu": detect_cpu(),
        "logical_cpus": os.cpu_count() or 0,
    }


def extract_throughput_bytes(bench_meta: dict[str, Any]) -> int | None:
    tp = bench_meta.get("throughput")
    if isinstance(tp, dict):
        if "Bytes" in tp:
            return int(tp["Bytes"])
        if "BytesDecimal" in tp:
            return int(tp["BytesDecimal"])
    return None


def load_criterion_results(criterion_dir: Path) -> dict[str, dict[str, Any]]:
    if not criterion_dir.exists():
        raise SystemExit(
            f"Criterion output directory not found: {criterion_dir}\n"
            "Run `make bench` first."
        )

    results: dict[str, dict[str, Any]] = {}
    for est_path in sorted(criterion_dir.rglob("new/estimates.json")):
        bench_dir = est_path.parent.parent
        bench_json = est_path.parent / "benchmark.json"
        if not bench_json.exists():
            continue

        estimates = json.loads(est_path.read_text())
        meta = json.loads(bench_json.read_text())

        full_id = meta.get("full_id") or str(bench_dir.relative_to(criterion_dir))
        median = estimates["median"]
        mean = estimates["mean"]
        std_dev = estimates["std_dev"]
        median_ns = float(median["point_estimate"])
        ci_low_ns = float(median["confidence_interval"]["lower_bound"])
        ci_high_ns = float(median["confidence_interval"]["upper_bound"])

        tp_bytes = extract_throughput_bytes(meta)
        tp_mib_s = None
        if tp_bytes and median_ns > 0:
            tp_mib_s = round((tp_bytes / (1024 * 1024)) / (median_ns / 1e9), 2)

        results[full_id] = {
            "group": meta.get("group_id", full_id.split("/", 1)[0]),
            "median_ns": round(median_ns, 3),
            "ci_lower_ns": round(ci_low_ns, 3),
            "ci_upper_ns": round(ci_high_ns, 3),
            "mean_ns": round(float(mean["point_estimate"]), 3),
            "std_dev_ns": round(float(std_dev["point_estimate"]), 3),
            "throughput_bytes": tp_bytes,
            "throughput_mib_s": tp_mib_s,
        }

    if not results:
        raise SystemExit(
            f"No Criterion `new/estimates.json` files found under {criterion_dir}."
        )
    return dict(sorted(results.items()))


def load_latency_results(latency_json: Path) -> dict[str, dict[str, Any]]:
    if not latency_json.exists():
        return {}
    raw = json.loads(latency_json.read_text())
    return {entry["name"]: entry for entry in raw}


def fmt_ns(ns: float) -> str:
    if ns < 1_000.0:
        return f"{ns:.2f} ns"
    if ns < 1_000_000.0:
        return f"{ns / 1_000.0:.2f} µs"
    if ns < 1_000_000_000.0:
        return f"{ns / 1_000_000.0:.2f} ms"
    return f"{ns / 1_000_000_000.0:.2f} s"


def render_summary_markdown(payload: dict[str, Any]) -> str:
    meta = payload["metadata"]
    benchmarks: dict[str, dict[str, Any]] = payload["benchmarks"]
    latency: dict[str, dict[str, Any]] = payload.get("latency_load", {})

    lines = [
        "# Flywheel Benchmark Baseline",
        "",
        "Generated by `python3 bench/capture.py --write`.",
        "",
        "## Environment",
        "",
        "| Field | Value |",
        "| --- | --- |",
        f"| Commit | `{meta['git_commit']}` (`{meta['git_branch']}`) |",
        f"| Captured (UTC) | `{meta['captured_at_utc']}` |",
        f"| Compiler | `{meta['rustc']}` |",
        f"| Host OS | `{meta['os']}` |",
        f"| CPU | `{meta['cpu']}` ({meta['logical_cpus']} logical CPUs) |",
        "",
        "## Criterion Micro, Read, Write & Proxy-Ingest Benchmarks",
        "",
        "| Benchmark | Median | 95% CI | Std Dev | Throughput |",
        "| --- | ---: | ---: | ---: | ---: |",
    ]

    for name, entry in benchmarks.items():
        med = fmt_ns(entry["median_ns"])
        ci = f"[{fmt_ns(entry['ci_lower_ns'])}, {fmt_ns(entry['ci_upper_ns'])}]"
        sd = fmt_ns(entry["std_dev_ns"])
        tp = f"{entry['throughput_mib_s']:.1f} MiB/s" if entry["throughput_mib_s"] is not None else "—"
        lines.append(f"| `{name}` | {med} | {ci} | {sd} | {tp} |")

    if latency:
        lines.extend(
            [
                "",
                "## Concurrency, Upstream Latency & Router Hop Tail-Latency Percentiles",
                "",
                "| Scenario | Conc | RTT | p50 | p95 | p99 | Max | Throughput | Upstream Hits |",
                "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
            ]
        )
        for name, entry in latency.items():
            rtt = f"{entry['injected_latency_ms']} ms" if entry["injected_latency_ms"] else "0 ms"
            up = str(entry["upstream_hits"]) if entry.get("upstream_hits") is not None else "—"
            tp = f"{entry['throughput_rps']:.1f} req/s"
            if entry.get("throughput_mib_s") is not None:
                tp += f" ({entry['throughput_mib_s']:.1f} MiB/s)"
            lines.append(
                f"| `{name}` | {entry['concurrency']} | {rtt} | "
                f"{entry['p50_ms']:.3f} ms | {entry['p95_ms']:.3f} ms | "
                f"{entry['p99_ms']:.3f} ms | {entry['max_ms']:.3f} ms | {tp} | {up} |"
            )

    lines.append("")
    return "\n".join(lines)


def compare_baselines(
    baseline_path: Path,
    criterion_dir: Path,
    latency_json: Path,
    threshold_pct: float,
) -> int:
    baseline_data = json.loads(baseline_path.read_text())
    base_benches: dict[str, dict[str, Any]] = baseline_data["benchmarks"]
    curr_benches = load_criterion_results(criterion_dir)

    all_names = sorted(set(base_benches) | set(curr_benches))
    regressions = 0

    print(
        f"Comparing Criterion results against {baseline_path} (threshold: +{threshold_pct:.1f}%)\n"
    )
    print("| Benchmark | Baseline | Current | Delta | Status |")
    print("| --- | ---: | ---: | ---: | --- |")

    for name in all_names:
        base = base_benches.get(name)
        curr = curr_benches.get(name)
        if base is None:
            print(f"| `{name}` | — | {fmt_ns(curr['median_ns'])} | new | NEW |")
            continue
        if curr is None:
            print(f"| `{name}` | {fmt_ns(base['median_ns'])} | — | missing | MISSING |")
            continue

        b_med = base["median_ns"]
        c_med = curr["median_ns"]
        delta_pct = ((c_med - b_med) / b_med) * 100.0 if b_med > 0 else 0.0
        disjoint_slower = curr["ci_lower_ns"] > base["ci_upper_ns"]
        disjoint_faster = curr["ci_upper_ns"] < base["ci_lower_ns"]

        if delta_pct > threshold_pct and disjoint_slower:
            status = "REGRESSION"
            regressions += 1
        elif delta_pct < -threshold_pct and disjoint_faster:
            status = "IMPROVED"
        else:
            status = "OK"

        sign = "+" if delta_pct >= 0 else ""
        print(
            f"| `{name}` | {fmt_ns(b_med)} | {fmt_ns(c_med)} | {sign}{delta_pct:.1f}% | {status} |"
        )

    base_latency: dict[str, dict[str, Any]] = baseline_data.get("latency_load", {})
    curr_latency = load_latency_results(latency_json)
    if base_latency or curr_latency:
        print(f"\nComparing tail-latency scenarios (p95 threshold: +{threshold_pct:.1f}%)\n")
        print("| Scenario | Base p50 | Curr p50 | Base p95 | Curr p95 | p95 Delta | Status |")
        print("| --- | ---: | ---: | ---: | ---: | ---: | --- |")
        for name in sorted(set(base_latency) | set(curr_latency)):
            base = base_latency.get(name)
            curr = curr_latency.get(name)
            if base is None:
                print(
                    f"| `{name}` | — | {curr['p50_ms']:.3f} ms | — | {curr['p95_ms']:.3f} ms | new | NEW |"
                )
                continue
            if curr is None:
                print(
                    f"| `{name}` | {base['p50_ms']:.3f} ms | — | {base['p95_ms']:.3f} ms | — | missing | MISSING |"
                )
                continue
            b_p95 = base["p95_ms"]
            c_p95 = curr["p95_ms"]
            delta_pct = ((c_p95 - b_p95) / b_p95) * 100.0 if b_p95 > 0 else 0.0
            if delta_pct > threshold_pct and (c_p95 - b_p95) > 0.5:
                status = "REGRESSION"
                regressions += 1
            elif delta_pct < -threshold_pct and (b_p95 - c_p95) > 0.5:
                status = "IMPROVED"
            else:
                status = "OK"
            sign = "+" if delta_pct >= 0 else ""
            print(
                f"| `{name}` | {base['p50_ms']:.3f} ms | {curr['p50_ms']:.3f} ms | "
                f"{b_p95:.3f} ms | {c_p95:.3f} ms | {sign}{delta_pct:.1f}% | {status} |"
            )

    print()
    if regressions > 0:
        print(f"FAILED: {regressions} benchmark(s) regressed beyond +{threshold_pct:.1f}%.")
        return 1
    print("PASSED: no statistically significant regressions above threshold.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Capture or compare Flywheel Criterion and latency-load baselines."
    )
    parser.add_argument(
        "--criterion-dir",
        type=Path,
        default=DEFAULT_CRITERION_DIR,
        help="Path to Criterion output directory (default: target/criterion).",
    )
    parser.add_argument(
        "--latency-json",
        type=Path,
        default=DEFAULT_LATENCY_JSON,
        help="Path to latency_load JSON output (default: target/latency_load.json).",
    )
    parser.add_argument(
        "--write",
        action="store_true",
        help="Write bench/baseline/latest.json and bench/baseline/summary.md.",
    )
    parser.add_argument(
        "--json-out",
        type=Path,
        default=DEFAULT_JSON_OUT,
        help="Output JSON path when --write is set.",
    )
    parser.add_argument(
        "--md-out",
        type=Path,
        default=DEFAULT_MD_OUT,
        help="Output Markdown summary path when --write is set.",
    )
    parser.add_argument(
        "--compare",
        type=Path,
        default=None,
        help="Compare current Criterion + latency-load output against a saved baseline JSON file.",
    )
    parser.add_argument(
        "--threshold",
        type=float,
        default=15.0,
        help="Percentage regression threshold for --compare (default: 15.0).",
    )
    args = parser.parse_args()

    if args.compare is not None:
        return compare_baselines(
            args.compare, args.criterion_dir, args.latency_json, args.threshold
        )

    if args.write:
        benchmarks = load_criterion_results(args.criterion_dir)
        latency = load_latency_results(args.latency_json)
        payload = {
            "metadata": collect_host_metadata(),
            "benchmarks": benchmarks,
            "latency_load": latency,
        }
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(payload, indent=2) + "\n")
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(render_summary_markdown(payload))
        print(
            f"Wrote {len(benchmarks)} Criterion benchmarks and {len(latency)} latency scenarios to "
            f"{args.json_out.relative_to(REPO_ROOT)} and {args.md_out.relative_to(REPO_ROOT)}"
        )
        return 0

    parser.print_help()
    return 2


if __name__ == "__main__":
    sys.exit(main())
