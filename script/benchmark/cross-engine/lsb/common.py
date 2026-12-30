# SPDX-FileCopyrightText: 2026 LakeSoul Contributors
#
# SPDX-License-Identifier: Apache-2.0
"""Result log, timers and process sampling shared by all tracks."""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import threading
import time
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psutil

BUCKET = os.environ.get("AWS_BUCKET", "lsbench")
ROOT = Path(os.environ.get("LSB_ROOT", "/opt/lsbench"))
RESULTS = Path(os.environ.get("LSB_RESULTS", ROOT / "results"))
CPUS = int(os.environ.get("LSB_CPUS", os.cpu_count() or 1))
MEM_GB = int(os.environ.get("LSB_MEM_GB", "8"))

# Server processes, matched against the command line. Embedded engines are
# covered by sampling the benchmark process itself.
SERVERS = {
    "lakesoul": ("lakesoul pg_endpoint",),
    "doris": ("doris_be", "org.apache.doris.DorisFE"),
}


class Sampler:
    """Peak RSS and CPU seconds of this process tree plus named servers."""

    def __init__(self, servers: Iterable[str] = (), interval: float = 0.25) -> None:
        self._patterns = tuple(p for s in servers for p in SERVERS[s])
        self._interval = interval
        self._stop = threading.Event()
        self._cpu: dict[int, tuple[float, float]] = {}
        self.peak_rss = 0

    def _processes(self) -> list[psutil.Process]:
        me = psutil.Process()
        found = {me.pid: me, **{p.pid: p for p in me.children(recursive=True)}}
        if self._patterns:
            for proc in psutil.process_iter(["cmdline"]):
                line = " ".join(proc.info["cmdline"] or ())
                if any(p in line for p in self._patterns) and "tmux" not in line:
                    found[proc.pid] = proc
        return list(found.values())

    def _sample(self) -> None:
        rss = 0
        for proc in self._processes():
            try:
                rss += proc.memory_info().rss
                times = proc.cpu_times()
                used = times.user + times.system
                first = self._cpu.get(proc.pid, (used, used))[0]
                self._cpu[proc.pid] = (first, used)
            except psutil.Error:
                continue
        self.peak_rss = max(self.peak_rss, rss)

    def _loop(self) -> None:
        while not self._stop.wait(self._interval):
            self._sample()

    def __enter__(self) -> Sampler:
        self._sample()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join()
        self._sample()

    @property
    def cpu_seconds(self) -> float:
        return sum(last - first for first, last in self._cpu.values())


class Log:
    """Appends one JSON object per measurement to ``results/<track>.jsonl``."""

    def __init__(self, track: str, system: str, **labels: Any) -> None:
        RESULTS.mkdir(parents=True, exist_ok=True)
        self._path = RESULTS / f"{track}.jsonl"
        self._base = {
            "run_id": os.environ.get("LSB_RUN_ID", time.strftime("%Y%m%dT%H%M%S")),
            "track": track,
            "system": system,
            "cpus": CPUS,
            "mem_gb": MEM_GB,
            **labels,
        }
        self._servers = [s for s in SERVERS if system.startswith(s)]

    def write(self, step: str, **values: Any) -> None:
        row = {**self._base, "at": time.time(), "step": step, **values}
        with self._path.open("a") as out:
            out.write(json.dumps(row, default=str) + "\n")
        shown = {k: v for k, v in values.items() if k not in ("got", "runs")}
        print(f"[{self._base['system']}] {step} {shown}", flush=True)

    @contextmanager
    def timed(self, step: str, **values: Any):
        extra: dict[str, Any] = {}
        with Sampler(self._servers) as sampler:
            start = time.perf_counter()
            yield extra
            seconds = time.perf_counter() - start
        self.write(
            step,
            seconds=round(seconds, 4),
            peak_rss_mb=sampler.peak_rss >> 20,
            cpu_seconds=round(sampler.cpu_seconds, 2),
            **values,
            **extra,
        )

    def query(
        self,
        name: str,
        run: Callable[[], Any],
        *,
        expected: Any = None,
        warm: int = 5,
        same: Callable[[Any, Any], bool] | None = None,
        **values: Any,
    ) -> None:
        """One run after dropping the page cache, then ``warm`` repeats.

        A wrong answer is logged with ``valid=false`` and must not be ranked.
        A failure is logged with its message instead of aborting the track.
        """
        drop_page_cache()
        runs: list[float] = []
        got = None
        try:
            with Sampler(self._servers) as sampler:
                for _ in range(warm + 1):
                    start = time.perf_counter()
                    got = run()
                    runs.append(time.perf_counter() - start)
        except Exception as error:  # noqa: BLE001 - the failure is the result
            self.write("query", query=name, valid=False, error=str(error)[:500], **values)
            return
        valid = None if expected is None else (same or equal)(got, expected)
        self.write(
            "query",
            query=name,
            valid=valid,
            cold_s=round(runs[0], 4),
            warm_s=round(statistics.median(runs[1:] or runs), 4),
            runs=[round(r, 4) for r in runs],
            peak_rss_mb=sampler.peak_rss >> 20,
            got=None if valid else got,
            **values,
        )


def equal(got: Any, expected: Any) -> bool:
    return normalize(got) == normalize(expected)


def normalize(rows: Any) -> list[list[Any]]:
    return [[int(v) if v is not None else None for v in row] for row in rows]


def drop_page_cache() -> None:
    subprocess.run(
        ["sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=False
    )
