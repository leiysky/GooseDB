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

"""Counts the round trips an installed wheel makes to an object store.

The store is s1, which reports per-key request counts. A single Parquet
file must take no more than two round trips before the first result, and an Iceberg
table no more than three for its metadata plus one for a data-file footer; the
limits are the ones the project promised, and they are asserted here rather than
described, so a release cannot quietly start taking more.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq

# What each way of reading must not exceed today, and what it is meant to reach. The
# limit is the number this build was measured at, so a regression shows up at once; the
# target is what the promise in the issue says, and the two close as the engine improves.
# Metadata and data requests are counted apart, because the promise is about the
# metadata a read has to discover before it can ask for the data at all.
CASES = {
    # A single Parquet file has no metadata to discover: one length probe and one read.
    "parquet": {"total": 2, "target": 2},
    # A named metadata document is read with one request, then the manifest list and the
    # manifest once each. Reaching a table by its directory costs one more, for finding
    # the current metadata document in the first place.
    "iceberg-metadata-json": {"metadata": 3, "target": 3, "data": 1},
    "iceberg-table-directory": {"metadata": 4, "target": 4, "data": 1},
    "iceberg-by-name-warm": {"metadata": None, "target": 4, "data": None},
    "iceberg-by-name-cold": {"metadata": None, "target": 5, "data": None},
}


def stats(store, prefix):
    with urllib.request.urlopen(f"{store}/__stats?prefix={prefix}") as response:
        return json.load(response)


def requests_by_key(store, prefix):
    """The number of requests each key under `prefix` received, by request type."""
    snapshot = stats(store, prefix)
    return {
        key: dict(kinds) for key, kinds in snapshot["by_key_request_type"].items()
    }


def difference(before, after):
    """What each key was asked for while a query ran."""
    taken = {}
    for key, kinds in after.items():
        for kind, count in kinds.items():
            delta = count - before.get(key, {}).get(kind, 0)
            if delta > 0:
                taken.setdefault(key, {})[kind] = delta
    return taken


def query_count(db, sql):
    return db.sql(sql).fetchall()[0][0]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--store", required=True, help="URL of the object store")
    parser.add_argument("--root", required=True, help="directory the store serves")
    parser.add_argument("--bucket", default="goose")
    arguments = parser.parse_args()

    store = arguments.store.rstrip("/")
    root = arguments.root
    bucket = arguments.bucket

    import pygoose

    # The store is reached through a scoped credential in the workspace, which is the
    # supported way to point a session at a non-AWS endpoint.
    workspace = f"""
secret local s3 {{
  scope = "s3://{bucket}/"
  access_key_id = "test"
  secret_access_key = "test"
  endpoint = "{store}"
  region = "us-east-1"
}}
mount lake goose "s3://{bucket}"
"""

    scratch = tempfile.mkdtemp()
    try:
        # A single Parquet file, and an Iceberg table written by the engine itself so
        # the fixture always matches what the engine expects to read.
        table = pa.table({"id": list(range(64)), "value": [id * 2 for id in range(64)]})
        pq.write_table(table, os.path.join(root, "single.parquet"))

        # The table is written through the store, so its metadata points at store paths
        # and the fixture is exactly what the engine would produce.
        with pygoose.connect(workspace=workspace) as db:
            db.sql(
                "CREATE TABLE events USING ICEBERG LOCATION "
                f"'s3://{bucket}/events' AS SELECT * FROM (VALUES (1, 2), (3, 4)) AS t(a, b)"
            )

        catalog_workspace = workspace + f'\nmount catalog iceberg "s3://{bucket}/warehouse" {{ auth = secret.local }}'
        with pygoose.connect(workspace=catalog_workspace) as db:
            db.sql("CREATE TABLE catalog.sales.named (id BIGINT)")
        with pygoose.connect(workspace=catalog_workspace) as db:
            db.sql("INSERT INTO catalog.sales.named VALUES (19), (23)")
        with pygoose.connect(workspace=catalog_workspace) as db:
            db.sql("CREATE TABLE catalog.sales.archive AS SELECT SUM(id) AS total FROM catalog.sales.named")
        with pygoose.connect(workspace=catalog_workspace) as db:
            if query_count(db, "SELECT total FROM catalog.sales.archive") != 42:
                raise AssertionError("Named Iceberg CTAS did not read back the two appended rows")

        measured_cases = {}
        with pygoose.connect(workspace=workspace) as db:
            # Each way of reaching the same table is measured on its own, because each
            # pays for a different amount of discovery.
            for name, sql, prefix in [
                (
                    "parquet",
                    f"SELECT count(*) FROM read_parquet('s3://{bucket}/single.parquet')",
                    "single.parquet",
                ),
                (
                    "iceberg-table-directory",
                    f"SELECT count(*) FROM read_iceberg('s3://{bucket}/events')",
                    "events/",
                ),
                (
                    "iceberg-metadata-json",
                    "SELECT count(*) FROM read_iceberg("
                    f"'s3://{bucket}/events/metadata/v1.metadata.json')",
                    "events/",
                ),
            ]:
                before = requests_by_key(store, prefix)
                rows = query_count(db, sql)
                taken = difference(before, requests_by_key(store, prefix))
                metadata = sum(
                    sum(kinds.values())
                    for key, kinds in taken.items()
                    if not key.endswith(".parquet")
                )
                data = sum(
                    sum(kinds.values())
                    for key, kinds in taken.items()
                    if key.endswith(".parquet")
                )
                if name == "parquet":
                    # For one file the split that matters is probe versus read.
                    probes = sum(kinds.get("head", 0) for kinds in taken.values())
                    reads = sum(
                        kinds.get("range", 0) + kinds.get("get", 0)
                        for kinds in taken.values()
                    )
                    measured_cases[name] = {"metadata": probes, "data": reads}
                else:
                    measured_cases[name] = {"metadata": metadata, "data": data}
                if name == "parquet":
                    parquet_rows = rows
                else:
                    iceberg_rows = rows
                print(
                    f"{name}: {rows} rows, {metadata} metadata requests, "
                    f"{data} data requests"
                )
                for key, kinds in sorted(taken.items()):
                    print(f"  {kinds} {key}")
    finally:
        shutil.rmtree(scratch, ignore_errors=True)

    failures = []
    if parquet_rows != 64:
        failures.append(f"the Parquet file returned {parquet_rows} rows, expected 64")
    if iceberg_rows != 2:
        failures.append(f"the Iceberg table returned {iceberg_rows} rows, expected 2")
    for name, measured in measured_cases.items():
        case = CASES[name]
        if "total" in case:
            total = measured["metadata"] + measured["data"]
            print(
                f"{name}: {measured['metadata']} length probes, {measured['data']} reads, "
                f"{total} total; target {case['target']}"
            )
            if total > case["total"]:
                failures.append(
                    f"{name} took {total} requests, above the limit of {case['total']}"
                )
            continue
        for kind in ("metadata", "data"):
            count = measured[kind]
            limit = case.get(kind)
            if limit is not None and count > limit:
                failures.append(
                    f"{name} took {count} {kind} requests, above the limit of {limit}"
                )
        print(
            f"{name}: {measured['metadata']} metadata, {measured['data']} data; "
            f"target {case['target']} metadata"
        )
    for name in CASES:
        if name not in measured_cases:
            print(f"{name}: not measured in this request budget")
    for failure in failures:
        print(f"FAILED: {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
