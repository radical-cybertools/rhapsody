#!/usr/bin/env python3
"""Turn the JSON of ``load.py`` runs into tables and plots (Phase 1 baseline).

Reads every ``*.json`` written by ``load.py`` in RUN_DIR (one per arm) and writes:

- ``steps.csv``: one row per ramp step per arm;
- ``envelope.json`` and ``envelope.md``: per arm, the capacity envelope:
  ``C_plateau`` (the highest delivered rate: once the arm saturates, delivered rate equals
  capacity), ``C_sustained`` (the highest step whose delivered rate kept within 5% of offered
  and whose backlog stayed under one second of load), CPU per completion and p99 latency at
  those points, and the retention phase's memory per finished task (f) and retained objects;
- ``delivered.svg``, ``latency_p99.svg``, ``cpu_per_completion.svg``: one line per arm,
  against the offered rate (log scale);
- ``pyspy-<arm>.txt`` for every ``*.pyspy.txt``: the top functions by own samples, and the
  samples per thread;
- ``fence.csv`` and ``fence.md``, if ``fence-<raw|rhapsody>-<nodes>n.log`` files exist (the
  fence benchmarks of ``jobs/baseline.sh``): tasks/s per batch size, node count and script.
  Those scripts time N tasks to ``batch.fence()``, so their rate is how fast Batch completes
  tasks, not how fast results reach the caller.

No dependency beyond the standard library: the plots are written as plain SVG.

Usage::

    python report.py RUN_DIR
"""

from __future__ import annotations

import csv
import json
import math
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any

STEP_FIELDS = [
    "arm",
    "target_rate",
    "offered_rate",
    "delivered_rate",
    "backlog_end",
    "failed",
    "latency_p50_s",
    "latency_p99_s",
    "latency_max_s",
    "cpu_us_per_completion",
    "rss_bytes",
    "ddict_used_bytes",
    "ddict_keys",
    "fetch_p50_s",
    "fetch_p99_s",
    "fetch_busy_fraction",
    "stopped",
]
COLORS = ["#2563eb", "#dc2626", "#16a34a", "#9333ea", "#ea580c", "#0891b2"]


def arm_label(run: dict[str, Any], path: Path) -> str:
    config = run.get("config", {})
    if "arm" in config:
        return f"{config['arm']}-logs-{config['task_logs']}"
    return path.stem


def envelope(run: dict[str, Any]) -> dict[str, Any]:
    steps = [s for s in run.get("steps", []) if s.get("phase") == "ramp"]
    out: dict[str, Any] = {
        "ok": run.get("ok"),
        "totals": run.get("totals"),
        "drain": run.get("drain"),
    }
    if steps:
        plateau = max(steps, key=lambda s: s["delivered_rate"])
        kept_up = [
            s
            for s in steps
            if s["delivered_rate"] >= 0.95 * s["offered_rate"]
            and s["backlog_end"] <= max(1.0, s["target_rate"])
        ]
        sustained = max(kept_up, key=lambda s: s["delivered_rate"]) if kept_up else None
        out.update(
            {
                "C_plateau": plateau["delivered_rate"],
                "cpu_us_at_plateau": plateau["cpu_us_per_completion"],
                "p99_s_at_plateau": plateau["latency_p99_s"],
                "C_sustained": sustained["delivered_rate"] if sustained else None,
                "cpu_us_at_sustained": sustained["cpu_us_per_completion"] if sustained else None,
                "p99_s_at_sustained": sustained["latency_p99_s"] if sustained else None,
                "stopped": steps[-1]["stopped"],
            }
        )
        keys = [s.get("ddict_keys") for s in steps if s.get("ddict_keys") is not None]
        used = [s.get("ddict_used_bytes") for s in steps if s.get("ddict_used_bytes") is not None]
        if keys and used and keys[-1]:
            out["ddict_bytes_per_key_end"] = round(used[-1] / keys[-1], 1)
            out["ddict_used_bytes_end"] = used[-1]
    retention = run.get("retention")
    if retention:
        out["f_rss_bytes_per_finished_task"] = retention.get("rss_bytes_per_finished_task")
        before, after = retention.get("retained_before", {}), retention.get("retained_after", {})
        finished = retention.get("delivered") or 0
        out["retained_per_finished_task"] = {
            k: (
                round((after[k] - before[k]) / finished, 3)
                if finished and after.get(k) is not None and before.get(k) is not None
                else None
            )
            for k in after
        }
    return out


# --------------------------------------------------------------------------- SVG


def svg_chart(
    title: str, y_label: str, series: dict[str, list[tuple[float, float]]], log_y: bool = False
) -> str:
    width, height, left, right, top, bottom = 760, 440, 80, 190, 40, 60
    points = [p for pts in series.values() for p in pts if p[1] is not None and p[0] > 0]
    if not points:
        return f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="80"><text x="10" y="40">{title}: no data</text></svg>'
    xs = [math.log10(x) for x, _ in points]
    ys = [math.log10(y) if log_y else y for _, y in points if (y > 0 or not log_y)]
    x0, x1 = min(xs), max(xs)
    y0, y1 = (min(ys), max(ys)) if log_y else (0.0, max(ys) * 1.05 or 1.0)
    x1 = x1 if x1 > x0 else x0 + 1
    y1 = y1 if y1 > y0 else y0 + 1

    def px(x: float) -> float:
        return left + (math.log10(x) - x0) / (x1 - x0) * (width - left - right)

    def py(y: float) -> float:
        v = math.log10(y) if log_y else y
        return height - bottom - (v - y0) / (y1 - y0) * (height - top - bottom)

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" font-family="sans-serif" font-size="12">',
        f'<text x="{width / 2}" y="22" text-anchor="middle" font-size="15">{title}</text>',
        f'<line x1="{left}" y1="{height - bottom}" x2="{width - right}" y2="{height - bottom}" stroke="#555"/>',
        f'<line x1="{left}" y1="{top}" x2="{left}" y2="{height - bottom}" stroke="#555"/>',
        f'<text x="{(left + width - right) / 2}" y="{height - 15}" text-anchor="middle">offered rate (tasks/s, log scale)</text>',
        f'<text x="18" y="{(top + height - bottom) / 2}" text-anchor="middle" transform="rotate(-90 18 {(top + height - bottom) / 2})">{y_label}</text>',
    ]
    for k in range(math.floor(x0), math.ceil(x1) + 1):
        for m in (1, 2, 5):
            x = m * 10**k
            if x0 <= math.log10(x) <= x1:
                parts.append(
                    f'<line x1="{px(x):.1f}" y1="{height - bottom}" x2="{px(x):.1f}" y2="{height - bottom + 5}" stroke="#555"/>'
                )
                parts.append(
                    f'<text x="{px(x):.1f}" y="{height - bottom + 18}" text-anchor="middle">{x:g}</text>'
                )
    for i in range(6):
        v = y0 + (y1 - y0) * i / 5
        y = 10**v if log_y else v
        parts.append(f'<text x="{left - 6}" y="{py(y) + 4:.1f}" text-anchor="end">{y:.3g}</text>')
        parts.append(
            f'<line x1="{left}" y1="{py(y):.1f}" x2="{width - right}" y2="{py(y):.1f}" stroke="#ddd"/>'
        )
    for i, (name, pts) in enumerate(series.items()):
        color = COLORS[i % len(COLORS)]
        valid = [(x, y) for x, y in pts if y is not None and x > 0 and (y > 0 or not log_y)]
        if valid:
            path = " ".join(f"{px(x):.1f},{py(y):.1f}" for x, y in valid)
            parts.append(
                f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{path}"/>'
            )
            for x, y in valid:
                parts.append(f'<circle cx="{px(x):.1f}" cy="{py(y):.1f}" r="3" fill="{color}"/>')
        parts.append(
            f'<rect x="{width - right + 15}" y="{top + 20 * i}" width="12" height="12" fill="{color}"/>'
        )
        parts.append(f'<text x="{width - right + 32}" y="{top + 20 * i + 10}">{name}</text>')
    parts.append("</svg>")
    return "\n".join(parts)


# --------------------------------------------------------------------------- py-spy


def summarize_pyspy(path: Path, top: int = 25) -> str:
    """Own samples per function and samples per thread, from py-spy's raw (collapsed) output."""
    own: Counter[str] = Counter()
    threads: Counter[str] = Counter()
    total = 0
    for line in path.read_text(errors="replace").splitlines():
        stack, _, count = line.rpartition(" ")
        if not stack or not count.isdigit():
            continue
        n = int(count)
        frames = stack.split(";")
        total += n
        threads[frames[0]] += n
        own[frames[-1]] += n
    lines = [
        f"py-spy samples: {total} (CPU-active samples of the client process)",
        "",
        "Samples per thread:",
    ]
    lines += (
        [f"  {n:8d}  {100 * n / total:5.1f}%  {name}" for name, n in threads.most_common()]
        if total
        else []
    )
    lines += ["", f"Top {top} functions by own samples:"]
    lines += (
        [f"  {n:8d}  {100 * n / total:5.1f}%  {name}" for name, n in own.most_common(top)]
        if total
        else []
    )
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------- fence benchmarks

FENCE_LOG = re.compile(r"^fence-(raw|rhapsody)-(\d+)n\.log$")
FENCE_ROW = re.compile(r"^\s*(\d+)\s+(\d+(?:\.\d*)?)\s*$")


def parse_fence_log(path: Path) -> list[tuple[int, float]]:
    """The (num tasks, tasks/s) rows printed after the benchmark's "num tasks" header."""
    rows: list[tuple[int, float]] = []
    in_table = False
    for line in path.read_text(errors="replace").splitlines():
        if line.lstrip().startswith("num tasks"):
            in_table = True
            continue
        match = FENCE_ROW.match(line) if in_table else None
        if match:
            rows.append((int(match.group(1)), float(match.group(2))))
    return rows


def write_fence(root: Path) -> str | None:
    found = []
    for path in sorted(root.glob("fence-*.log")):
        match = FENCE_LOG.match(path.name)
        if match:
            found.append((match.group(1), int(match.group(2)), parse_fence_log(path)))
    if not found:
        return None
    found.sort(key=lambda f: (f[0], f[1]))
    with open(root / "fence.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["script", "nodes", "num_tasks", "tasks_per_s"])
        for script, nodes, rows in found:
            for num_tasks, rate in rows:
                writer.writerow([script, nodes, num_tasks, rate])
    sizes = sorted({n for _, _, rows in found for n, _ in rows})
    lines = [
        "Fence benchmarks (tasks/s to batch.fence(), not delivery to the caller):",
        "",
        "| script | nodes | " + " | ".join(f"{n} tasks" for n in sizes) + " |",
        "|" + "---|" * (2 + len(sizes)),
    ]
    for script, nodes, rows in found:
        by_size = dict(rows)
        cells = [f"{by_size[n]:.0f}" if n in by_size else "-" for n in sizes]
        lines.append(f"| {script} | {nodes} | " + " | ".join(cells) + " |")
    text = "\n".join(lines) + "\n"
    (root / "fence.md").write_text(text)
    return text


# --------------------------------------------------------------------------- main


def main(run_dir: str) -> int:
    root = Path(run_dir)
    runs: dict[str, dict[str, Any]] = {}
    for path in sorted(root.glob("*.json")):
        if path.name in ("envelope.json", "summary.json"):
            continue
        try:
            run = json.loads(path.read_text())
        except json.JSONDecodeError:
            print(f"skip {path}: not JSON", file=sys.stderr)
            continue
        if "steps" not in run and "error" not in run:
            continue
        runs[
            arm_label(run, path) + ("" if not run.get("config", {}).get("profile") else "-profiled")
        ] = run

    measured = {k: v for k, v in runs.items() if not k.endswith("-profiled")}
    with open(root / "steps.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=STEP_FIELDS, extrasaction="ignore")
        writer.writeheader()
        for arm, run in measured.items():
            for step in run.get("steps", []):
                if step.get("phase") == "ramp":
                    writer.writerow({"arm": arm, **step})

    env = {arm: envelope(run) for arm, run in measured.items()}
    for arm, run in measured.items():
        if "error" in run:
            env[arm]["error"] = run["error"]
    (root / "envelope.json").write_text(json.dumps(env, indent=2))

    header = "| arm | ok | C plateau (tasks/s) | CPU µs/task at plateau | C sustained | p99 s at sustained | f (RSS B/finished task) |"
    rows = [header, "|" + "---|" * 7]
    for arm, e in env.items():
        rows.append(
            f"| {arm} | {e.get('ok')} | {e.get('C_plateau')} | {e.get('cpu_us_at_plateau')} | {e.get('C_sustained')} | "
            f"{e.get('p99_s_at_sustained')} | {e.get('f_rss_bytes_per_finished_task')} |"
        )
    (root / "envelope.md").write_text("\n".join(rows) + "\n")

    def series(field: str) -> dict[str, list[tuple[float, float]]]:
        return {
            arm: [
                (s["offered_rate"], s.get(field))
                for s in run.get("steps", [])
                if s.get("phase") == "ramp"
            ]
            for arm, run in measured.items()
        }

    (root / "delivered.svg").write_text(
        svg_chart("Delivered vs offered rate", "delivered (tasks/s)", series("delivered_rate"))
    )
    (root / "latency_p99.svg").write_text(
        svg_chart(
            "Submit-to-delivery latency, p99",
            "p99 latency (s, log)",
            series("latency_p99_s"),
            log_y=True,
        )
    )
    (root / "cpu_per_completion.svg").write_text(
        svg_chart("Client CPU per completion", "CPU µs per task", series("cpu_us_per_completion"))
    )

    for path in sorted(root.glob("*.pyspy.txt")):
        name = path.name.replace(".json.pyspy.txt", "").replace(".pyspy.txt", "")
        (root / f"pyspy-{name}.txt").write_text(summarize_pyspy(path))

    print((root / "envelope.md").read_text())
    fence = write_fence(root)
    if fence:
        print(fence)
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    sys.exit(main(sys.argv[1]))
