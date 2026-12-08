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

"""Adds a raw paired benchmark run to the SF100 history shown on the docs site.

Each run becomes a compact dataset at
docs/.vitepress/data/sf100-history/<revision>.json, and index.json in the same
directory is rebuilt from every run file (ordered by GooseDB commit date). The
newest entry of the index is the run the homepage and /benchmarks/ show first.

Usage:
  # Add or replace a run (the commit date comes from `git log`; pass the
  # measurement date with --date, otherwise the commit date is shown):
  python3 scripts/bench/export_site_json.py \
    --input ./sf100-paired.json --date 2026-12-08

  # Only rebuild index.json from the run files already in the history:
  python3 scripts/bench/export_site_json.py --reindex
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
from pathlib import Path
from statistics import geometric_mean, median

REPO_ROOT = Path(__file__).resolve().parents[2]
HISTORY_DIR = REPO_ROOT / "docs" / ".vitepress" / "data" / "sf100-history"

# Same definition as the /benchmarks/ page: GooseDB's median is lower but the
# paired median ratio is within 1% of parity (run-to-run noise).
NEAR_TIE_RATIO = 0.99


def pair_parity(raw: dict) -> dict:
    """Counts verified pairs: both engines verified, equal row counts."""
    pairs = verified = spill = resident = 0
    for qdata in raw["queries"].values():
        for p in qdata["pairs"]:
            g, d = p["goose"], p["duck"]
            pairs += 1
            if g["verified"] and d["verified"] and g["rows"] == d["rows"]:
                verified += 1
            spill += g["spill_bytes"] + d["spill_bytes"]
            resident += g.get("resident_input_bytes", 0) + d.get("resident_input_bytes", 0)
    return {
        "pairs": pairs,
        "verified_pairs": verified,
        "spill_bytes": spill,
        "resident_input_bytes": resident,
        "source": "raw",
    }


def git_commit_date(revision: str) -> str:
    out = subprocess.run(
        ["git", "-C", str(REPO_ROOT), "log", "-1", "--format=%cI", revision],
        check=True,
        capture_output=True,
        text=True,
    )
    return out.stdout.strip()


def build_site_dataset(raw: dict, run_date: str, commit_date: str | None = None) -> dict:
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
        "commit_date": commit_date,
        "goose_revision": raw["goose_revision"][:8],
        "goose_commit": raw["goose_revision"],
        "duckdb_version": raw["duckdb_version"],
        "threads": raw["threads"],
        "memory_gib": raw["memory_gib"],
        "pairs_per_query": raw["pairs_per_query"],
        "complete": bool(raw.get("complete", False)),
        "parity": pair_parity(raw),
        "summary": summary_out,
        "queries": queries_out,
    }


def index_entry(run: dict, file_name: str) -> dict:
    queries = run["queries"]
    s = run["summary"]["all"]
    return {
        "revision": run["goose_revision"],
        "commit": run.get("goose_commit", run["goose_revision"]),
        "file": file_name,
        "date": run["date"],
        "date_source": run.get("date_source", "measured"),
        "commit_date": run["commit_date"],
        "duckdb_version": run["duckdb_version"],
        "count": s["count"],
        "goose_total_s": s["goose_total_s"],
        "duck_total_s": s["duck_total_s"],
        "total_ratio": round(s["goose_total_s"] / s["duck_total_s"], 4),
        "geomean_ratio": s["geomean_ratio"],
        "faster": sum(1 for q in queries if q["goose_faster"]),
        "slower": sum(1 for q in queries if not q["goose_faster"]),
        "near_tie": sum(1 for q in queries if q["goose_faster"] and q["ratio"] >= NEAR_TIE_RATIO),
        "rss_higher": sum(1 for q in queries if q["goose_rss_gib"] > q["duck_rss_gib"]),
        "rss_geomean_ratio": s["rss_geomean_ratio"],
        "parity": run["parity"],
    }


def check_run(run: dict, name: str) -> None:
    """Rejects runs the history must not show: partial runs or any unverified pair."""
    problems = []
    if not run.get("complete"):
        problems.append("run is not marked complete")
    if len(run["queries"]) != run["summary"]["all"]["count"]:
        problems.append("query count does not match summary")
    if not run.get("commit_date"):
        problems.append("missing commit_date")
    parity = run.get("parity") or {}
    if parity.get("pairs", 0) == 0 or parity.get("verified_pairs") != parity.get("pairs"):
        problems.append(f"parity {parity.get('verified_pairs')}/{parity.get('pairs')} verified pairs")
    if parity.get("spill_bytes", 0) != 0:
        problems.append(f"spilled {parity['spill_bytes']} bytes")
    if problems:
        raise SystemExit(f"{name}: " + "; ".join(problems))


def rebuild_index(history_dir: Path) -> list[dict]:
    entries = []
    for path in sorted(history_dir.glob("*.json")):
        if path.name == "index.json":
            continue
        run = json.loads(path.read_text())
        check_run(run, path.name)
        if path.stem != run["goose_revision"]:
            raise SystemExit(f"{path.name}: file name must be the 8-char revision {run['goose_revision']}")
        entries.append(index_entry(run, path.name))
    entries.sort(key=lambda e: e["commit_date"])
    index = {"near_tie_ratio": NEAR_TIE_RATIO, "runs": entries}
    (history_dir / "index.json").write_text(json.dumps(index, indent=2) + "\n")
    return entries


def main() -> None:
    p = argparse.ArgumentParser(description="Add a paired benchmark run to the SF100 site history.")
    p.add_argument("--input", help="Raw JSON produced by paired_cold.py")
    p.add_argument(
        "--date",
        help="Measurement date (YYYY-MM-DD); when omitted the commit date is used and marked as such",
    )
    p.add_argument("--commit-date", help="GooseDB commit date (ISO 8601); defaults to `git log -1 --format=%%cI`")
    p.add_argument("--history-dir", default=str(HISTORY_DIR), help="Site history directory")
    p.add_argument("--reindex", action="store_true", help="Only rebuild index.json from existing run files")
    args = p.parse_args()

    history_dir = Path(args.history_dir)
    history_dir.mkdir(parents=True, exist_ok=True)
    if not args.reindex:
        if not args.input:
            p.error("--input is required unless --reindex is given")
        raw_bytes = Path(args.input).read_bytes()
        raw = json.loads(raw_bytes)
        commit_date = args.commit_date or git_commit_date(raw["goose_revision"])
        run_date = args.date or commit_date[:10]
        out = build_site_dataset(raw, run_date, commit_date)
        out["date_source"] = "measured" if args.date else "commit"
        out["source_sha256"] = hashlib.sha256(raw_bytes).hexdigest()
        check_run(out, args.input)
        dest = history_dir / f"{out['goose_revision']}.json"
        dest.write_text(json.dumps(out, indent=2) + "\n")
        print(f"Wrote {len(out['queries'])} queries to {dest}")

    entries = rebuild_index(history_dir)
    for e in entries:
        print(
            f"{e['revision']} {e['date']} total {e['goose_total_s']:.3f} vs {e['duck_total_s']:.3f} s "
            f"({e['total_ratio']:.3f}x) geomean {e['geomean_ratio']:.3f}x faster {e['faster']}/{e['count']} "
            f"near-tie {e['near_tie']} higher-RSS {e['rss_higher']} parity "
            f"{e['parity']['verified_pairs']}/{e['parity']['pairs']}"
        )


if __name__ == "__main__":
    main()
