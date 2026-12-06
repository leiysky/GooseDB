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

"""Capture and diff normalized EXPLAIN plans across a SQL query suite.

Supports two workflows:
  1. capture --goose <bin> --warehouse <dir> --queries-dir <dir> --output <dir>
  2. diff    --baseline <dirA> --candidate <dirB> [--expect-empty-diff]
     diff    --baseline-bin <binA> --candidate-bin <binB>
             --warehouse <dir> --queries-dir <dir> [--expect-empty-diff]
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
import difflib
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest

BEGIN_PREFIX = "__GOOSE_PLAN_BEGIN__:"
END_PREFIX = "__GOOSE_PLAN_END__:"


def natural_sort_key(text: str):
    return [int(tok) if tok.isdigit() else tok.lower() for tok in re.split(r"(\d+)", text)]


def strip_leading_comments(sql: str) -> str:
    i = 0
    n = len(sql)
    while i < n:
        while i < n and sql[i].isspace():
            i += 1
        if i + 1 < n and sql[i : i + 2] == "--":
            nl = sql.find("\n", i + 2)
            i = n if nl == -1 else nl + 1
        elif i + 1 < n and sql[i : i + 2] == "/*":
            end = sql.find("*/", i + 2)
            i = n if end == -1 else end + 2
        else:
            break
    return sql[i:]


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into top-level statements, respecting strings and comments."""
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql)
    in_single = False
    in_double = False
    in_line_comment = False
    block_comment_depth = 0

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if block_comment_depth > 0:
            if ch == "/" and nxt == "*":
                buf.append("/*")
                block_comment_depth += 1
                i += 2
            elif ch == "*" and nxt == "/":
                buf.append("*/")
                block_comment_depth -= 1
                i += 2
            else:
                buf.append(ch)
                i += 1
            continue

        if in_single:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":
                    buf.append("'")
                    i += 2
                    continue
                in_single = False
            i += 1
            continue

        if in_double:
            buf.append(ch)
            if ch == '"':
                if nxt == '"':
                    buf.append('"')
                    i += 2
                    continue
                in_double = False
            i += 1
            continue

        if ch == "-" and nxt == "-":
            buf.append("--")
            in_line_comment = True
            i += 2
            continue
        if ch == "/" and nxt == "*":
            buf.append("/*")
            block_comment_depth = 1
            i += 2
            continue
        if ch == "'":
            buf.append(ch)
            in_single = True
            i += 1
            continue
        if ch == '"':
            buf.append(ch)
            in_double = True
            i += 1
            continue
        if ch == ";":
            stmt = "".join(buf).strip()
            if strip_leading_comments(stmt):
                statements.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if strip_leading_comments(tail):
        statements.append(tail)
    return statements


def is_explainable_query(stmt: str) -> bool:
    head = strip_leading_comments(stmt).lstrip("(").lstrip()
    match = re.match(r"([A-Za-z_]+)", head)
    if not match:
        return False
    kw = match.group(1).upper()
    return kw in ("SELECT", "WITH", "VALUES", "TABLE")


def build_explain_fragment(name: str, sql: str, verbose: bool) -> str:
    prefix = "EXPLAIN VERBOSE" if verbose else "EXPLAIN"
    lines = [f"SELECT '{BEGIN_PREFIX}{name}';"]
    for stmt in split_sql_statements(sql):
        if is_explainable_query(stmt):
            lines.append(f"{prefix} {stmt};")
        else:
            lines.append(f"{stmt};")
    lines.append(f"SELECT '{END_PREFIX}{name}';")
    return "\n".join(lines)


def parse_marked_output(stdout: str, names: list[str]) -> tuple[dict[str, str], dict[str, str]]:
    """Extract per-query EXPLAIN output between BEGIN and END sentinels.

    Returns `(plans, errors)`. Every captured plan must have a matching END sentinel
    and a non-empty normalized body.
    """
    lines = stdout.splitlines()
    result: dict[str, str] = {}
    errors: dict[str, str] = {}
    i = 0
    n = len(lines)
    name_set = set(names)

    while i < n:
        line = lines[i].strip()
        if line.startswith(BEGIN_PREFIX):
            qname = line[len(BEGIN_PREFIX) :]
            if qname in name_set:
                i += 1
                # TSV output prints column header + value row for the sentinel SELECT.
                if i < n and lines[i].strip() == f"{BEGIN_PREFIX}{qname}":
                    i += 1
                body: list[str] = []
                end_marker = f"{END_PREFIX}{qname}"
                while i < n and lines[i].strip() != end_marker:
                    body.append(lines[i].rstrip())
                    i += 1
                if i >= n or lines[i].strip() != end_marker:
                    errors[qname] = f"missing END sentinel ({end_marker})"
                    continue
                # Skip END marker (header + value row).
                while i < n and lines[i].strip() == end_marker:
                    i += 1
                plan = normalize_plan("\n".join(body))
                if not plan:
                    errors[qname] = "empty plan output"
                else:
                    result[qname] = plan
                continue
        i += 1
    for qname in names:
        if qname not in result and qname not in errors:
            errors[qname] = f"missing BEGIN sentinel ({BEGIN_PREFIX}{qname})"
    return result, errors


def normalize_plan(plan: str) -> str:
    """Normalize trailing whitespace and blank edge lines while preserving plan semantics."""
    lines = [line.rstrip() for line in plan.splitlines()]
    while lines and not lines[0]:
        lines.pop(0)
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines) + ("\n" if lines else "")


def load_queries(
    queries_dir: Path | None,
    query_suite: Path | None,
    filter_substr: str | None,
) -> tuple[dict[str, str], Path | None]:
    if queries_dir is not None and query_suite is not None:
        raise ValueError("Pass only one of --queries-dir or --query-suite")
    if queries_dir is None and query_suite is None:
        raise ValueError("One of --queries-dir or --query-suite is required")

    queries: dict[str, str] = {}
    inferred_warehouse: Path | None = None

    if queries_dir is not None:
        sql_files = sorted(queries_dir.glob("*.sql"), key=lambda p: natural_sort_key(p.stem))
        if not sql_files:
            raise ValueError(f"No .sql files found in {queries_dir}")
        for path in sql_files:
            name = path.stem
            if filter_substr and filter_substr.lower() not in name.lower():
                continue
            queries[name] = path.read_text(encoding="utf-8")
    else:
        assert query_suite is not None
        suite = json.loads(query_suite.read_text(encoding="utf-8"))
        root = query_suite.parent
        tables = suite.get("tables", {})
        roots = set()
        for tbl in tables.values():
            if tbl.get("format") == "parquet":
                for f in tbl.get("files", []):
                    roots.add((root / f).resolve().parent)
        if len(roots) == 1:
            inferred_warehouse = roots.pop()
        for name in sorted(suite.get("queries", {}), key=natural_sort_key):
            if filter_substr and filter_substr.lower() not in name.lower():
                continue
            queries[name] = suite["queries"][name]

    if not queries:
        raise ValueError("No queries selected after filtering")
    return queries, inferred_warehouse


def run_goose_script(
    goose_bin: Path,
    warehouse: Path,
    script: str,
    threads: int,
    memory_limit: str,
) -> subprocess.CompletedProcess[str]:
    with tempfile.NamedTemporaryFile("w", suffix=".sql", encoding="utf-8", delete=True) as tmp:
        tmp.write(script)
        tmp.flush()
        cmd = [
            str(goose_bin),
            "sql",
            "--no-config",
            "--no-workspace",
            "--warehouse",
            str(warehouse),
            "--threads",
            str(threads),
            "--memory-limit",
            memory_limit,
            "--format",
            "tsv",
            "-f",
            tmp.name,
        ]
        return subprocess.run(cmd, capture_output=True, text=True, check=False)


def capture_plans(
    goose_bin: Path,
    warehouse: Path,
    queries: dict[str, str],
    threads: int,
    memory_limit: str,
    verbose: bool,
    jobs: int,
) -> tuple[dict[str, str], dict[str, str]]:
    """Capture normalized EXPLAIN plans. Uses one session first; falls back per-query on error."""
    names = list(queries.keys())
    explainable_names: list[str] = []
    pre_errors: dict[str, str] = {}
    for name in names:
        stmts = split_sql_statements(queries[name])
        if not any(is_explainable_query(s) for s in stmts):
            pre_errors[name] = "no explainable SQL statement"
        else:
            explainable_names.append(name)

    if not pre_errors and explainable_names:
        full_script = "\n".join(
            build_explain_fragment(name, queries[name], verbose) for name in explainable_names
        ) + "\n"
        proc = run_goose_script(goose_bin, warehouse, full_script, threads, memory_limit)
        if proc.returncode == 0:
            parsed, parse_errors = parse_marked_output(proc.stdout, explainable_names)
            if len(parsed) == len(explainable_names) and not parse_errors:
                return parsed, {}

    # Fallback: isolate per-query execution so one failing query does not block others.
    plans: dict[str, str] = {}
    errors: dict[str, str] = dict(pre_errors)

    def run_one(name: str) -> tuple[str, str | None, str | None]:
        frag = build_explain_fragment(name, queries[name], verbose) + "\n"
        res = run_goose_script(goose_bin, warehouse, frag, threads, memory_limit)
        if res.returncode != 0:
            msg = (res.stderr or res.stdout).strip() or f"exit code {res.returncode}"
            return name, None, msg
        parsed, parse_errors = parse_marked_output(res.stdout, [name])
        if name in parse_errors:
            return name, None, parse_errors[name]
        if name not in parsed:
            return name, None, "missing plan sentinel in stdout"
        return name, parsed[name], None

    with ThreadPoolExecutor(max_workers=max(1, jobs)) as pool:
        for name, plan, err in pool.map(run_one, explainable_names):
            if err is not None:
                errors[name] = err
            else:
                assert plan is not None
                plans[name] = plan
    return plans, errors


def save_capture(
    output_dir: Path,
    plans: dict[str, str],
    errors: dict[str, str],
    meta: dict,
) -> None:
    for name, plan in plans.items():
        if not plan.strip():
            raise ValueError(f"Refusing to save empty plan for query {name!r}")
    output_dir.mkdir(parents=True, exist_ok=True)
    for old in output_dir.glob("*.plan"):
        old.unlink()
    for name, plan in plans.items():
        (output_dir / f"{name}.plan").write_text(plan, encoding="utf-8")
    manifest = {
        **meta,
        "query_count": len(plans) + len(errors),
        "captured": sorted(plans.keys(), key=natural_sort_key),
        "failed": errors,
    }
    (output_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


def load_capture(capture_dir: Path) -> tuple[dict[str, str], dict[str, str]]:
    if not capture_dir.is_dir():
        raise ValueError(f"Plan capture directory does not exist: {capture_dir}")
    plans: dict[str, str] = {}
    for p in sorted(capture_dir.glob("*.plan"), key=lambda x: natural_sort_key(x.stem)):
        content = p.read_text(encoding="utf-8")
        if not content.strip():
            raise ValueError(f"Empty plan file: {p}")
        plans[p.stem] = content
    manifest_path = capture_dir / "manifest.json"
    errors: dict[str, str] = {}
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        errors = manifest.get("failed", {})
        expected = set(manifest.get("captured", []))
        actual = set(plans.keys())
        if expected != actual:
            missing = sorted(expected - actual, key=natural_sort_key)
            extra = sorted(actual - expected, key=natural_sort_key)
            raise ValueError(
                f"Manifest mismatch in {capture_dir}: missing={missing}, extra={extra}"
            )
    if not plans and not errors:
        raise ValueError(f"Empty plan capture directory: {capture_dir}")
    return plans, errors


def diff_captures(
    base_plans: dict[str, str],
    base_errors: dict[str, str],
    cand_plans: dict[str, str],
    cand_errors: dict[str, str],
    base_label: str = "baseline",
    cand_label: str = "candidate",
) -> dict:
    all_names = sorted(
        set(base_plans) | set(cand_plans) | set(base_errors) | set(cand_errors),
        key=natural_sort_key,
    )
    unchanged: list[str] = []
    changed: list[str] = []
    added: list[str] = []
    removed: list[str] = []
    failed: dict[str, dict[str, str | None]] = {}
    diffs: dict[str, str] = {}

    for name in all_names:
        b_err = base_errors.get(name)
        c_err = cand_errors.get(name)
        if b_err is not None or c_err is not None:
            failed[name] = {"baseline": b_err, "candidate": c_err}
            continue
        b = base_plans.get(name)
        c = cand_plans.get(name)
        if b is None:
            added.append(name)
            continue
        if c is None:
            removed.append(name)
            continue
        if not b.strip() or not c.strip():
            failed[name] = {
                "baseline": "empty plan" if not b.strip() else None,
                "candidate": "empty plan" if not c.strip() else None,
            }
            continue
        if b == c:
            unchanged.append(name)
        else:
            changed.append(name)
            diff_text = "".join(
                difflib.unified_diff(
                    b.splitlines(keepends=True),
                    c.splitlines(keepends=True),
                    fromfile=f"{base_label}/{name}.plan",
                    tofile=f"{cand_label}/{name}.plan",
                    n=2,
                )
            )
            diffs[name] = diff_text

    return {
        "total": len(all_names),
        "non_empty_compared": len(unchanged) + len(changed),
        "unchanged": len(unchanged),
        "changed": len(changed),
        "added": len(added),
        "removed": len(removed),
        "failed": len(failed),
        "changed_queries": changed,
        "added_queries": added,
        "removed_queries": removed,
        "failed_queries": failed,
        "diffs": diffs,
    }


def cmd_capture(args: argparse.Namespace) -> int:
    queries, inferred_warehouse = load_queries(args.queries_dir, args.query_suite, args.filter)
    warehouse = args.warehouse or inferred_warehouse
    if warehouse is None:
        raise ValueError("--warehouse is required")
    plans, errors = capture_plans(
        args.goose,
        warehouse,
        queries,
        args.threads,
        args.memory_limit,
        args.verbose,
        args.jobs,
    )
    meta = {
        "goose": str(args.goose),
        "warehouse": str(warehouse),
        "threads": args.threads,
        "memory_limit": args.memory_limit,
        "verbose": args.verbose,
    }
    save_capture(args.output, plans, errors, meta)
    print(
        f"Captured {len(plans)}/{len(queries)} plans into {args.output}"
        + (f" ({len(errors)} failed)" if errors else "")
    )
    if errors:
        for name, msg in sorted(errors.items(), key=lambda kv: natural_sort_key(kv[0])):
            print(f"  FAILED {name}: {msg}", file=sys.stderr)
        return 1
    return 0


def cmd_diff(args: argparse.Namespace) -> int:
    if args.baseline_bin and args.candidate_bin:
        queries, inferred_warehouse = load_queries(
            args.queries_dir, args.query_suite, args.filter
        )
        warehouse = args.warehouse or inferred_warehouse
        if warehouse is None:
            raise ValueError("--warehouse is required when comparing binaries")
        base_plans, base_errors = capture_plans(
            args.baseline_bin,
            warehouse,
            queries,
            args.threads,
            args.memory_limit,
            args.verbose,
            args.jobs,
        )
        cand_plans, cand_errors = capture_plans(
            args.candidate_bin,
            warehouse,
            queries,
            args.threads,
            args.memory_limit,
            args.verbose,
            args.jobs,
        )
        if args.save_baseline:
            save_capture(
                args.save_baseline, base_plans, base_errors, {"goose": str(args.baseline_bin)}
            )
        if args.save_candidate:
            save_capture(
                args.save_candidate, cand_plans, cand_errors, {"goose": str(args.candidate_bin)}
            )
        base_label = args.baseline_bin.name
        cand_label = args.candidate_bin.name
    elif args.baseline and args.candidate:
        base_plans, base_errors = load_capture(args.baseline)
        cand_plans, cand_errors = load_capture(args.candidate)
        base_label = str(args.baseline)
        cand_label = str(args.candidate)
    elif args.baseline and args.candidate_bin:
        base_plans, base_errors = load_capture(args.baseline)
        queries, inferred_warehouse = load_queries(
            args.queries_dir, args.query_suite, args.filter
        )
        warehouse = args.warehouse or inferred_warehouse
        if warehouse is None:
            raise ValueError("--warehouse is required when capturing candidate")
        cand_plans, cand_errors = capture_plans(
            args.candidate_bin,
            warehouse,
            queries,
            args.threads,
            args.memory_limit,
            args.verbose,
            args.jobs,
        )
        if args.save_candidate:
            save_capture(
                args.save_candidate, cand_plans, cand_errors, {"goose": str(args.candidate_bin)}
            )
        base_label = str(args.baseline)
        cand_label = args.candidate_bin.name
    else:
        raise ValueError(
            "Provide (--baseline and --candidate), (--baseline and --candidate-bin), "
            "or (--baseline-bin and --candidate-bin)"
        )

    report = diff_captures(
        base_plans, base_errors, cand_plans, cand_errors, base_label=base_label, cand_label=cand_label
    )
    expected_count = args.expect_count if args.expect_count is not None else report["total"]
    print(
        f"Compared {report['non_empty_compared']}/{expected_count} non-empty plans "
        f"(total={report['total']} unchanged={report['unchanged']} "
        f"changed={report['changed']} added={report['added']} removed={report['removed']} "
        f"failed={report['failed']})"
    )
    if report["changed_queries"]:
        print("Changed queries:", ", ".join(report["changed_queries"]))
    if report["added_queries"]:
        print("Added queries:", ", ".join(report["added_queries"]))
    if report["removed_queries"]:
        print("Removed queries:", ", ".join(report["removed_queries"]))
    if report["failed_queries"]:
        print("Failed queries:", ", ".join(report["failed_queries"].keys()), file=sys.stderr)

    if args.diff_out:
        args.diff_out.parent.mkdir(parents=True, exist_ok=True)
        args.diff_out.write_text(
            "\n".join(report["diffs"][q] for q in report["changed_queries"]), encoding="utf-8"
        )
    elif args.show_diffs:
        for q in report["changed_queries"]:
            print(report["diffs"][q])

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    if report["total"] == 0 or report["non_empty_compared"] == 0:
        print("Error: no non-empty query plans were compared", file=sys.stderr)
        return 1
    if args.expect_count is not None and report["non_empty_compared"] != args.expect_count:
        print(
            f"Error: expected {args.expect_count} non-empty plans, compared {report['non_empty_compared']}",
            file=sys.stderr,
        )
        return 1
    if report["failed"] > 0:
        return 1
    if args.expect_empty_diff and (
        report["changed"] > 0 or report["added"] > 0 or report["removed"] > 0
    ):
        return 1
    return 0


class PlanDiffSelfTest(unittest.TestCase):
    def test_split_sql_with_comments_quotes_and_views(self):
        sql = """
        -- leading comment with ; semicolon
        CREATE VIEW v1 AS SELECT ';' AS s /* block ; comment */ FROM t;
        SELECT * FROM v1 WHERE name = 'a''b;c';
        DROP VIEW v1;
        """
        stmts = split_sql_statements(sql)
        self.assertEqual(len(stmts), 3)
        self.assertFalse(is_explainable_query(stmts[0]))
        self.assertTrue(is_explainable_query(stmts[1]))
        self.assertFalse(is_explainable_query(stmts[2]))

    def test_multi_select_explain_fragment(self):
        sql = "WITH a AS (SELECT 1) SELECT * FROM a; SELECT 2;"
        frag = build_explain_fragment("multi", sql, verbose=False)
        self.assertIn("EXPLAIN WITH a AS (SELECT 1) SELECT * FROM a;", frag)
        self.assertIn("EXPLAIN SELECT 2;", frag)

    def test_parse_marked_output_and_diff(self):
        stdout = (
            f"{BEGIN_PREFIX}q1\n{BEGIN_PREFIX}q1\n"
            "== Physical Plan ==\nHashAgg(Single)\n"
            f"{END_PREFIX}q1\n{END_PREFIX}q1\n"
            f"{BEGIN_PREFIX}q2\n{BEGIN_PREFIX}q2\n"
            "== Physical Plan ==\nHashJoin\n"
            f"{END_PREFIX}q2\n{END_PREFIX}q2\n"
        )
        base, errs = parse_marked_output(stdout, ["q1", "q2"])
        self.assertEqual(errs, {})
        self.assertEqual(base["q1"], "== Physical Plan ==\nHashAgg(Single)\n")
        cand = dict(base)
        cand["q1"] = "== Physical Plan ==\nHashAgg(Final)\n  HashAgg(Partial)\n"
        report = diff_captures(base, {}, cand, {})
        self.assertEqual(report["total"], 2)
        self.assertEqual(report["non_empty_compared"], 2)
        self.assertEqual(report["unchanged"], 1)
        self.assertEqual(report["changed"], 1)
        self.assertEqual(report["changed_queries"], ["q1"])
        self.assertIn("-HashAgg(Single)", report["diffs"]["q1"])
        self.assertIn("+HashAgg(Final)", report["diffs"]["q1"])

    def test_parse_marked_output_requires_end_sentinel_and_non_empty_plan(self):
        missing_end = f"{BEGIN_PREFIX}q1\n{BEGIN_PREFIX}q1\n== Physical Plan ==\nScan\n"
        plans, errs = parse_marked_output(missing_end, ["q1"])
        self.assertEqual(plans, {})
        self.assertIn("missing END sentinel", errs["q1"])

        empty_body = f"{BEGIN_PREFIX}q1\n{BEGIN_PREFIX}q1\n\n{END_PREFIX}q1\n{END_PREFIX}q1\n"
        plans, errs = parse_marked_output(empty_body, ["q1"])
        self.assertEqual(plans, {})
        self.assertEqual(errs["q1"], "empty plan output")

    def test_load_capture_rejects_empty_dir_empty_plan_and_manifest_mismatch(self):
        with tempfile.TemporaryDirectory() as tmp:
            empty = Path(tmp) / "empty"
            empty.mkdir()
            with self.assertRaises(ValueError):
                load_capture(empty)
            zero = Path(tmp) / "zero"
            zero.mkdir()
            (zero / "q1.plan").write_text("", encoding="utf-8")
            with self.assertRaises(ValueError):
                load_capture(zero)
            mismatch = Path(tmp) / "mismatch"
            save_capture(mismatch, {"q1": "== Physical Plan ==\nScan\n"}, {}, {})
            (mismatch / "q1.plan").unlink()
            with self.assertRaises(ValueError):
                load_capture(mismatch)

    def test_comment_only_sql_and_expect_count_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            qdir = root / "queries"
            qdir.mkdir()
            (qdir / "q1.sql").write_text("-- only a comment\n/* block */\n", encoding="utf-8")
            fake_goose = root / "fake-goose"
            fake_goose.write_text(
                "#!/usr/bin/env python3\n"
                "import re, sys\n"
                "sql_path = sys.argv[sys.argv.index('-f') + 1]\n"
                "text = open(sql_path, encoding='utf-8').read()\n"
                "for line in text.splitlines():\n"
                "    m = re.match(r\"SELECT '(__GOOSE_PLAN_(?:BEGIN|END)__:[^']+)';\", line)\n"
                "    if m:\n"
                "        print(m.group(1))\n"
                "        print(m.group(1))\n"
                "    elif line.startswith('EXPLAIN'):\n"
                "        print('== Physical Plan ==')\n"
                "        print('Scan')\n",
                encoding="utf-8",
            )
            fake_goose.chmod(0o755)
            out_dir = root / "out"
            parser = build_parser()
            cap_args = parser.parse_args(
                [
                    "capture",
                    "--goose",
                    str(fake_goose),
                    "--warehouse",
                    str(root),
                    "--queries-dir",
                    str(qdir),
                    "--output",
                    str(out_dir),
                ]
            )
            self.assertEqual(cmd_capture(cap_args), 1)
            self.assertFalse((out_dir / "q1.plan").exists())

            # Two 0-byte .plan directories must fail diff --expect-empty-diff.
            z1, z2 = root / "z1", root / "z2"
            z1.mkdir()
            z2.mkdir()
            (z1 / "q1.plan").write_text("", encoding="utf-8")
            (z2 / "q1.plan").write_text("", encoding="utf-8")
            diff_zero = parser.parse_args(
                ["diff", "--baseline", str(z1), "--candidate", str(z2), "--expect-empty-diff"]
            )
            with self.assertRaises(ValueError):
                cmd_diff(diff_zero)

            # --expect-count rejects when fewer non-empty plans were compared.
            p1, p2 = root / "p1", root / "p2"
            save_capture(p1, {"q1": "== Physical Plan ==\nScan\n"}, {}, {})
            save_capture(p2, {"q1": "== Physical Plan ==\nScan\n"}, {}, {})
            diff_short = parser.parse_args(
                [
                    "diff",
                    "--baseline",
                    str(p1),
                    "--candidate",
                    str(p2),
                    "--expect-empty-diff",
                    "--expect-count",
                    "121",
                ]
            )
            self.assertEqual(cmd_diff(diff_short), 1)
            diff_ok = parser.parse_args(
                [
                    "diff",
                    "--baseline",
                    str(p1),
                    "--candidate",
                    str(p2),
                    "--expect-empty-diff",
                    "--expect-count",
                    "1",
                ]
            )
            self.assertEqual(cmd_diff(diff_ok), 0)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_exec_opts(p: argparse.ArgumentParser):
        p.add_argument("--warehouse", type=Path, help="Parquet directory passed to goose sql --warehouse")
        p.add_argument("--queries-dir", type=Path, help="Directory of *.sql files to explain")
        p.add_argument("--query-suite", type=Path, help="QuerySuite JSON manifest")
        p.add_argument("--filter", help="Only process queries whose name contains this substring")
        p.add_argument("--threads", type=int, default=16)
        p.add_argument("--memory-limit", default="96GiB")
        p.add_argument("--verbose", action="store_true", help="Use EXPLAIN VERBOSE instead of EXPLAIN")
        p.add_argument("--jobs", type=int, default=4, help="Fallback parallel workers if batch session fails")

    cap = sub.add_parser("capture", help="Capture normalized EXPLAIN plans to a directory")
    cap.add_argument("--goose", type=Path, required=True, help="Path to goose CLI binary")
    cap.add_argument("--output", type=Path, required=True, help="Directory to store *.plan files")
    add_exec_opts(cap)

    dif = sub.add_parser("diff", help="Diff captured plan directories or two goose binaries")
    dif.add_argument("--baseline", type=Path, help="Captured baseline plan directory")
    dif.add_argument("--candidate", type=Path, help="Captured candidate plan directory")
    dif.add_argument("--baseline-bin", type=Path, help="Baseline goose binary")
    dif.add_argument("--candidate-bin", type=Path, help="Candidate goose binary")
    dif.add_argument("--save-baseline", type=Path, help="Optionally persist captured baseline plans")
    dif.add_argument("--save-candidate", type=Path, help="Optionally persist captured candidate plans")
    dif.add_argument("--diff-out", type=Path, help="Write unified diffs for changed queries to file")
    dif.add_argument("--json-out", type=Path, help="Write machine-readable diff summary JSON")
    dif.add_argument("--show-diffs", action="store_true", help="Print unified diffs to stdout")
    dif.add_argument(
        "--expect-empty-diff",
        action="store_true",
        help="Exit non-zero if any query plan changed, was added/removed, or failed",
    )
    dif.add_argument(
        "--expect-count",
        type=int,
        help="Fail unless exactly N non-empty plans were compared",
    )
    add_exec_opts(dif)

    sub.add_parser("selftest", help="Run built-in unit tests")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.cmd == "selftest":
        suite = unittest.defaultTestLoader.loadTestsFromTestCase(PlanDiffSelfTest)
        res = unittest.TextTestRunner(verbosity=2).run(suite)
        return 0 if res.wasSuccessful() else 1
    if args.cmd == "capture":
        return cmd_capture(args)
    if args.cmd == "diff":
        return cmd_diff(args)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
