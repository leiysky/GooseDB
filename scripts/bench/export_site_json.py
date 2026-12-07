#!/usr/bin/env python3
# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Converts a raw paired benchmark JSON into the compact VitePress dataset JSON.

Usage:
  python3 scripts/bench/export_site_json.py \
    --input ./SF100-main-vs-duckdb-121-bb209dd6.json \
    --date 2026-12-07 \
    --output docs/.vitepress/data/sf100-bb209dd6.json
"""

from __future__ import annotations

import argparse
import json
from datetime import date
from pathlib import Path
from statistics import geometric_mean, median


def build_site_dataset(raw: dict, run_date: str) -> dict:
    queries_out = []
    rss_ratios = []
    g_cpu_total = 0.0
    d_cpu_total = 0.0

    for qid, qdata in raw["queries"].items():
        s = qdata["summary"]
        pairs = qdata["pairs"]
        g_cpu = median(p["goose"]["cpu_core_s"] for p in pairs)
        d_cpu = median(p["duck"]["cpu_core_s"] for p in pairs)
        g_cpu_total += g_cpu
        d_cpu_total += d_cpu
        g_rss = s["goose_peak_rss_median"]
        d_rss = s["duck_peak_rss_median"]
        if g_rss > 0 and d_rss > 0:
            rss_ratios.append(g_rss / d_rss)
        queries_out.append(
            {
                "id": qid,
                "suite": "tpch" if qid.startswith("Q") else "tpcds",
                "goose_s": round(s["goose_median_s"], 4),
                "duck_s": round(s["duck_median_s"], 4),
                "ratio": round(s["paired_ratio_median"], 4),
                "delta_ms": round(s["paired_delta_ms_median"], 1),
                "goose_rss_gib": round(g_rss / (1024**3), 2),
                "duck_rss_gib": round(d_rss / (1024**3), 2),
                "goose_faster": bool(s["goose_faster"]),
            }
        )

    queries_out.sort(key=lambda x: x["ratio"])

    summary_in = raw["summary"]
    summary_out: dict[str, dict] = {
        "all": {
            "count": summary_in["all"]["count"],
            "goose_total_s": round(summary_in["all"]["goose_total_s"], 3),
            "duck_total_s": round(summary_in["all"]["duck_total_s"], 3),
            "geomean_ratio": round(summary_in["all"]["geomean_goose_over_duck"], 4),
            "goose_wins": summary_in["all"]["goose_wins"],
            "duck_wins": summary_in["all"]["duck_wins"],
            "goose_cpu_s": round(g_cpu_total, 1),
            "duck_cpu_s": round(d_cpu_total, 1),
            "rss_geomean_ratio": round(geometric_mean(rss_ratios), 4) if rss_ratios else 1.0,
        }
    }
    for suite in ("tpch", "tpcds"):
        if suite in summary_in and summary_in[suite]:
            st = summary_in[suite]
            summary_out[suite] = {
                "count": st["count"],
                "goose_total_s": round(st["goose_total_s"], 3),
                "duck_total_s": round(st["duck_total_s"], 3),
                "geomean_ratio": round(st["geomean_goose_over_duck"], 4),
                "goose_wins": st["goose_wins"],
                "duck_wins": st["duck_wins"],
            }

    return {
        "date": run_date,
        "goose_revision": raw["goose_revision"][:8],
        "duckdb_version": raw["duckdb_version"],
        "threads": raw["threads"],
        "memory_gib": raw["memory_gib"],
        "pairs_per_query": raw["pairs_per_query"],
        "summary": summary_out,
        "queries": queries_out,
    }


def main() -> None:
    p = argparse.ArgumentParser(description="Export paired benchmark JSON to VitePress chart JSON.")
    p.add_argument("--input", required=True, help="Raw JSON produced by paired_cold.py")
    p.add_argument("--output", required=True, help="Destination site JSON path")
    p.add_argument("--date", default=date.today().isoformat(), help="Measurement date (YYYY-MM-DD)")
    args = p.parse_args()

    raw = json.loads(Path(args.input).read_text())
    out = build_site_dataset(raw, args.date)
    dest = Path(args.output)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(json.dumps(out, indent=2) + "\n")
    print(f"Wrote {len(out['queries'])} queries to {dest}")


if __name__ == "__main__":
    main()
