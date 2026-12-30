# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Build the benchmark report from the result logs.

usage: report.py RUN_ID [RUN_ID ...] --out DIR [--baseline lakesoul-spark]

Each run id is one repeat. A number in the report is the median over the
repeats, with the lowest and highest repeat next to it. Two leaderboards are
kept apart: "table formats", where every format is read by the same Spark, and
"whole systems", where every engine runs its own query path. LakeSoul appears
on both.

Judging, per the agreed plan: a system whose answers were wrong is listed and
not ranked; a gap under 10%, or smaller than the spread between repeats, is a
tie; cold and warm runs are reported separately.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any

from common import RESULTS

TIE = 0.10
FORMATS = ["lakesoul-spark", "paimon-spark", "iceberg-spark", "hudi-spark", "delta-spark"]
BOARDS = {
    "A": {
        "table formats": FORMATS,
        "whole systems": ["lakesoul-native", "ducklake-native", "doris-native", "lance-native"],
    },
    "B": {
        "table formats": FORMATS,
        "whole systems": ["lakesoul-native", "ducklake-native", "doris-native", "lance-native"],
    },
    "E": {
        "table formats": FORMATS,
        "whole systems": ["lakesoul-native", "ducklake-native", "doris-native", "lance-native"],
    },
    "C": {"whole systems": ["lakesoul-native", "lance-native", "doris-native", "pgvector-native"]},
    "D": {"whole systems": ["lakesoul-native", "lance-native", "doris-native"]},
}
TRACK_FILE = {"A": "upsert", "B": "tpch", "C": "vector", "D": "text", "E": "lookup"}
# Higher is better for these metrics; every other metric is a time or a size.
HIGHER = {"qps", "recall", "ndcg10", "recall100"}


def read(runs: list[str]) -> list[dict]:
    rows = []
    for track in TRACK_FILE.values():
        path = RESULTS / f"{track}.jsonl"
        if path.exists():
            rows += [json.loads(line) for line in path.read_text().splitlines()]
    return [r for r in rows if r["run_id"] in runs]


def key(row: dict) -> str:
    variant = row.get("variant", "default")
    return row["system"] if variant == "default" else f"{row['system']}:{variant}"


def spread(values: list[float]) -> dict[str, float] | None:
    values = [v for v in values if v is not None]
    if not values:
        return None
    return {"median": statistics.median(values), "low": min(values), "high": max(values)}


def per_run(rows: list[dict], pick) -> dict[str, dict[str, float]]:
    """``system -> run -> value`` for the rows ``pick`` maps to a number."""
    out: dict[str, dict[str, float]] = defaultdict(dict)
    for row in rows:
        value = pick(row)
        if value is not None:
            out[key(row)][row["run_id"]] = value
    return out


def summarize(table: dict[str, dict[str, float]]) -> dict[str, dict[str, float] | None]:
    return {system: spread(list(runs.values())) for system, runs in table.items()}


def geomean(values: list[float]) -> float:
    return math.exp(sum(math.log(max(v, 1e-6)) for v in values) / len(values))


def track_a(rows: list[dict]) -> dict[str, Any]:
    rows = [r for r in rows if r["track"] == "upsert"]
    invalid = sorted({key(r) for r in rows if r["step"] == "query" and r.get("valid") is False})
    last = max((r.get("round", 0) for r in rows), default=0)

    def seconds(step, **match):
        return per_run(
            rows,
            lambda r: r.get("seconds")
            if r["step"] == step and all(r.get(k) == v for k, v in match.items())
            else None,
        )

    def warm(rnd, state):
        # One number per run: the mean warm time of the three check queries.
        grouped: dict[tuple[str, str], list[float]] = defaultdict(list)
        for r in rows:
            if r["step"] == "query" and r.get("round") == rnd and r.get("state") == state:
                grouped[(key(r), r["run_id"])].append(r["warm_s"])
        out: dict[str, dict[str, float]] = defaultdict(dict)
        for (system, run), values in grouped.items():
            out[system][run] = statistics.mean(values)
        return out

    # Throughput per run is the median over rounds.
    rates: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["step"] == "upsert" and r["seconds"]:
            rates[key(r)][r["run_id"]].append(r["rows"] / r["seconds"])
    upsert_rows = {s: {run: statistics.median(v) for run, v in runs.items()} for s, runs in rates.items()}
    storage = per_run(
        rows,
        lambda r: r["bytes"] / 2**20
        if r["step"] == "storage" and r.get("state") == "updated"
        else None,
    )
    return {
        "invalid": invalid,
        "metrics": {
            "load_s": summarize(seconds("load")),
            "upsert_rows_s": summarize(upsert_rows),
            "query_loaded_s": summarize(warm(0, "loaded")),
            f"query_round{last}_s": summarize(warm(last, "updated")),
            "query_compacted_s": summarize(warm(last, "compacted")),
            "compact_s": summarize(seconds("compact")),
            "storage_mib": summarize(storage),
        },
        "rounds": last,
        "curve": curve(rows, last),
    }


def curve(rows: list[dict], last: int) -> dict[str, list[float | None]]:
    out: dict[str, list[float | None]] = {}
    for system in sorted({key(r) for r in rows}):
        points = []
        for rnd in range(last + 1):
            values = [
                r["warm_s"]
                for r in rows
                if key(r) == system and r["step"] == "query" and r.get("round") == rnd
            ]
            points.append(statistics.median(values) if values else None)
        out[system] = points
    return out


def track_b(rows: list[dict]) -> dict[str, Any]:
    rows = [r for r in rows if r["track"] == "tpch"]
    queries = [r for r in rows if r["step"] == "query"]
    invalid = sorted({key(r) for r in queries if r.get("valid") is not True})
    failed = sorted(
        {f"{key(r)} {r['query']}" + (f": {r['error'][:120]}" if r.get("error") else " wrong answer")
         for r in queries if r.get("valid") is not True}
    )
    result: dict[str, Any] = {"invalid": invalid, "failed": failed, "metrics": {}}
    for phase in ("warm", "cold"):
        grouped: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
        for r in queries:
            if r.get("valid") is True:
                grouped[key(r)][r["run_id"]].append(r[f"{phase}_s"])
        # A system ranks only when every query of every repeat was right.
        table = {
            s: {run: geomean(v) for run, v in runs.items()}
            for s, runs in grouped.items()
            if s not in invalid
        }
        result["metrics"][f"{phase}_geomean_s"] = summarize(table)
    load = defaultdict(lambda: defaultdict(float))
    for r in rows:
        if r["step"] == "load":
            load[key(r)][r["run_id"]] += r["seconds"]
    result["metrics"]["load_s"] = summarize(load)
    per_query: dict[str, dict[str, float]] = defaultdict(dict)
    for r in queries:
        if r.get("valid") is True:
            per_query[key(r)].setdefault(r["query"], []).append(r["warm_s"])
    result["per_query"] = {
        s: {q: statistics.median(v) for q, v in qs.items()} for s, qs in per_query.items()
    }
    return result


def track_c(rows: list[dict], target: float = 0.95) -> dict[str, Any]:
    rows = [r for r in rows if r["track"] == "vector"]
    result: dict[str, Any] = {"invalid": [], "metrics": {}, "curves": {}}
    systems = sorted({key(r) for r in rows})
    for case in ("all", "10pct", "1pct"):
        qps: dict[str, dict[str, float]] = defaultdict(dict)
        p99: dict[str, dict[str, float]] = defaultdict(dict)
        for system in systems:
            for run in sorted({r["run_id"] for r in rows}):
                points = [
                    r for r in rows
                    if key(r) == system and r["run_id"] == run and r["step"] == "search"
                    and r["case"] == case
                ]
                ok = [p for p in points if p["recall"] >= target]
                if ok:
                    best = max(ok, key=lambda p: p["qps"])
                    qps[system][run] = best["qps"]
                    p99[system][run] = best["p99_ms"]
                if case == "all":
                    result["curves"].setdefault(system, []).extend(
                        (p["recall"], p["qps"]) for p in points
                    )
        result["metrics"][f"qps_{case}"] = summarize(qps)
        result["metrics"][f"p99_{case}_ms"] = summarize(p99)
    result["metrics"]["build_s"] = summarize(
        per_run(rows, lambda r: r["seconds"] if r["step"] == "build" else None)
    )
    result["metrics"]["write_p99_ms"] = summarize(
        per_run(rows, lambda r: r["p99_ms"] if r["step"] == "write_load" else None)
    )
    result["metrics"]["recall_after_writes"] = summarize(
        per_run(rows, lambda r: r["recall_after"] if r["step"] == "write_load" else None)
    )
    result["best_recall"] = {
        s: max((r["recall"] for r in rows if key(r) == s and r["step"] == "search"), default=None)
        for s in systems
    }
    return result


def track_d(rows: list[dict]) -> dict[str, Any]:
    rows = [r for r in rows if r["track"] == "text"]
    return {
        "invalid": sorted({key(r) for r in rows if r["step"] == "quality" and r.get("failed")}),
        "metrics": {
            "ndcg10": summarize(per_run(rows, lambda r: r.get("ndcg10") if r["step"] == "quality" else None)),
            "recall100": summarize(per_run(rows, lambda r: r.get("recall100") if r["step"] == "quality" else None)),
            "p99_ms": summarize(per_run(rows, lambda r: r["p99_ms"] if r["step"] == "latency" else None)),
            "build_s": summarize(per_run(rows, lambda r: r["seconds"] if r["step"] == "build" else None)),
        },
    }


def track_e(rows: list[dict]) -> dict[str, Any]:
    rows = [r for r in rows if r["track"] == "lookup"]
    return {
        "invalid": sorted({key(r) for r in rows if r.get("valid") is False}),
        "metrics": {
            "p99_1client_ms": summarize(
                per_run(rows, lambda r: r["p99_ms"] if r.get("clients") == 1 and r.get("valid") else None)
            ),
            "p99_8clients_ms": summarize(
                per_run(rows, lambda r: r["p99_ms"] if r.get("clients") == 8 and r.get("valid") else None)
            ),
        },
    }


def verdict(base: dict | None, other: dict | None, metric: str) -> tuple[str, str]:
    """Relative gap and 领先 / 持平 / 落后 of ``base`` against ``other``."""
    if not base or not other:
        return "-", "-"
    higher = any(metric.startswith(h) or metric.endswith(h) for h in HIGHER)
    b, o = base["median"], other["median"]
    if b <= 0 or o <= 0:
        return "-", "-"
    ratio = b / o if higher else o / b
    gap = (ratio - 1) * 100
    overlap = not (base["low"] > other["high"] or other["low"] > base["high"])
    if abs(gap) < TIE * 100 or overlap:
        return f"{gap:+.0f}%", "持平"
    return f"{gap:+.0f}%", "领先" if gap > 0 else "落后"


def fmt(value: dict | None) -> str:
    if not value:
        return "-"
    m = value["median"]
    text = f"{m:,.0f}" if m >= 100 else f"{m:.3g}"
    if value["low"] != value["high"]:
        text += f" ({value['low']:.3g}–{value['high']:.3g})"
    return text


HEADLINE = {
    "A": "upsert_rows_s",
    "B": "warm_geomean_s",
    "C": "qps_all",
    "D": "ndcg10",
    "E": "p99_1client_ms",
}
TITLES = {
    "A": "A 主键更新",
    "B": "B TPC-H 衍生查询（非 TPC 官方结果）",
    "C": "C 向量检索",
    "D": "D 全文检索",
    "E": "E 主键点查",
}


def conclusion(track: str, data: dict, board: list[str]) -> list[str]:
    metric = HEADLINE[track]
    table = data["metrics"][metric]
    lines = []
    for system in board:
        if not system.startswith("lakesoul"):
            continue
        base = table.get(system)
        rivals = {
            s: v for s, v in table.items()
            if v and s.split(":")[0] in board and not s.startswith("lakesoul") and s not in data["invalid"]
        }
        if not base or system in data["invalid"] or not rivals:
            lines.append(f"| {TITLES[track]} | {fmt(base)} | - | - | 未排名 |")
            continue
        higher = metric in HIGHER or metric.startswith("qps")
        best = (max if higher else min)(rivals, key=lambda s: rivals[s]["median"])
        gap, call = verdict(base, rivals[best], metric)
        lines.append(f"| {TITLES[track]} · {system} | {fmt(base)} | {best} {fmt(rivals[best])} | {gap} | {call} |")
    return lines


def detail(data: dict, board: list[str]) -> list[str]:
    metrics = list(data["metrics"])
    systems = sorted(s for s in set().union(*[set(m) for m in data["metrics"].values()]) if s.split(":")[0] in board)
    lines = ["| 系统 | " + " | ".join(metrics) + " |", "|---|" + "---|" * len(metrics)]
    for s in systems:
        mark = " (答案错误或失败，不排名)" if s in data["invalid"] else ""
        lines.append(f"| {s}{mark} | " + " | ".join(fmt(data["metrics"][m].get(s)) for m in metrics) + " |")
    return lines


def charts(track: str, data: dict, out: Path) -> str | None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(8, 4.5))
    if track == "A" and data.get("curve"):
        for system, points in data["curve"].items():
            xs = [i for i, p in enumerate(points) if p is not None]
            ax.plot(xs, [points[i] for i in xs], marker="o", label=system)
        ax.set_xlabel("round")
        ax.set_ylabel("warm query time, mean of checks (s)")
    elif track == "B" and data.get("per_query"):
        queries = sorted({q for qs in data["per_query"].values() for q in qs})
        for system, qs in data["per_query"].items():
            ax.plot(queries, [qs.get(q) for q in queries], marker=".", label=system)
        ax.set_yscale("log")
        ax.set_ylabel("warm time (s)")
        ax.tick_params(axis="x", rotation=90)
    elif track == "C" and data.get("curves"):
        for system, points in data["curves"].items():
            points = sorted(points)
            ax.plot([p[0] for p in points], [p[1] for p in points], marker="o", label=system)
        ax.set_xlabel("recall@10")
        ax.set_ylabel("QPS, 8 clients")
    else:
        plt.close(fig)
        return None
    ax.legend(fontsize=7)
    ax.grid(alpha=0.3)
    fig.tight_layout()
    path = out / f"{track}.png"
    fig.savefig(path, dpi=120)
    plt.close(fig)
    return path.name


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    rows = read(args.runs)
    args.out.mkdir(parents=True, exist_ok=True)
    builders = {"A": track_a, "B": track_b, "C": track_c, "D": track_d, "E": track_e}
    results = {t: build(rows) for t, build in builders.items()}

    page = ["# LakeSoul 跨引擎基准报告", "", f"重复运行：{', '.join(args.runs)}。数值为中位数，括号内为最小–最大。", ""]
    for board_name in ("table formats", "whole systems"):
        page += [
            f"## 结论 · {'比表格式（同一 Spark）' if board_name == 'table formats' else '比整套系统（各自原生路径）'}",
            "",
            "| 场景 | LakeSoul | 最强对手 | 相对差距 | 判定 |",
            "|---|---|---|---|---|",
        ]
        for track, boards in BOARDS.items():
            if board_name in boards and results[track]["metrics"]:
                page += conclusion(track, results[track], boards[board_name])
        page.append("")
    for track, data in results.items():
        if not any(data["metrics"].values()):
            continue
        page += [f"## {TITLES[track]}", ""]
        for board_name, board in BOARDS[track].items():
            page += [f"### {board_name}", ""] + detail(data, board) + [""]
        if data.get("failed"):
            page += ["失败或答案错误：", ""] + [f"- {f}" for f in data["failed"]] + [""]
        if chart := charts(track, data, args.out):
            page += [f"![{track}]({chart})", ""]
    page += [
        "## 可信度说明",
        "",
        "- Doris 数据在本机磁盘，其余系统在同一对象存储（RustFS）上。",
        "- C 组沿用 VectorDBBench 的数据集与场景，但由本仓库脚本驱动，并非 VectorDBBench 本身。",
        "- B 组查询源自 TPC-H，结果不是 TPC 官方结果，不能与任何 TPC 公布值比较。",
        "- E 组 Spark 系统只测单客户端、十分之一的键数。",
        "- 版本、参数、失败明细见各 results/*.jsonl 与运行日志。",
    ]
    (args.out / "report.md").write_text("\n".join(page) + "\n")
    print(args.out / "report.md")


if __name__ == "__main__":
    main()
