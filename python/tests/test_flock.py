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

"""Exercise process-local Flock bindings with real loopback coordinator processes."""

import os
import sys
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(ROOT / "python" / "src"))

import pygoose
from pygoose import Flock, Size, compute
from pygoose.flock import LocalFlock, LocalProvisioner


class BindingTest(unittest.TestCase):
    def test_unknown_names_and_incompatible_options_fail_before_compute(self):
        with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
            pygoose.connect(flock="unknown")
        with self.assertRaises(ValueError):
            pygoose.connect("http://localhost", flock="analytics")
        with self.assertRaises(ValueError):
            pygoose.connect(flock="analytics", token="invalid")
        with self.assertRaises(ValueError):
            LocalFlock("invalid name")
        with self.assertRaises(ValueError):
            LocalFlock("analytics", max_workers=-1)

    def test_size_arguments_are_unambiguous(self):
        for kwargs in (dict(max_nodes=1), dict(size="M", flock="a"), dict(size="S", compute={}),
                       dict(size="S", max_nodes=True), dict(size="S", max_nodes=0),
                       dict(size="S", num_threads=1), dict(size="M", token="secret")):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                pygoose.connect(**kwargs)
        for cpu, memory in [(0, "1GiB"), (True, "2GiB"), (1, "0"), (1, "infinite")]:
            with self.assertRaises(ValueError):
                Size(cpu, memory)
        with self.assertRaises(ValueError):
            LocalFlock("demo", max_nodes=1, max_workers=0)

    def test_provider_resolves_before_start_and_owns_one_incarnation(self):
        provider = Mock()
        provider.resolve.return_value = Size(64, "256GiB")
        provider.start.return_value.coordinator_id = "original"
        provider.start.return_value.workers = 0
        with Flock("demo", size="XL", max_nodes=4, provider=provider) as group:
            provider.resolve.assert_called_once_with("XL", 4)
            self.assertEqual(group.describe().size, Size(64, "256GiB"))
            self.assertEqual(group.describe().nodes, 0)
            with self.assertRaises(pygoose.GooseError):
                group.attach("original")
            provider.start.assert_not_called()
            self.assertIs(group.acquire(), group.attach("original"))
            provider.start.assert_called_once_with(group.spec)
            self.assertEqual(group.describe().max_nodes, 4)
        provider.start.return_value.close.assert_called_once_with()

    def test_controller_failure_releases_the_original_group_only_once(self):
        provider = Mock()
        provider.resolve.return_value = Size(1, "1GiB")
        pool = provider.start.return_value
        pool.is_running.side_effect = pygoose.GooseError("controller unavailable")
        with Flock("demo", size="S", provider=provider) as group:
            group.acquire()
            with self.assertRaisesRegex(pygoose.GooseError, "controller unavailable"):
                group.describe()
            self.assertEqual(group.describe().state, "Suspended")
            pool.close.assert_called_once_with()
        provider.start.assert_called_once_with(group.spec)
        pool.close.assert_called_once_with()

    def test_direct_routing_does_not_start_a_provider_on_invalid_input_or_resume(self):
        class Provider:
            def acquire(self):
                raise AssertionError("must not start")

            def attach(self, coordinator_id):
                raise pygoose.GooseError("no original")

        with pygoose.connect(flock="analytics", compute={"analytics": Provider()}) as db:
            with self.assertRaises(ValueError):
                db.sql("SELECT ?", [])
            with self.assertRaises(ValueError):
                db.submit("  ")
            with self.assertRaises(ValueError):
                db.resume(True, coordinator_id="old")
            with self.assertRaisesRegex(pygoose.GooseError, "no original"):
                db.resume(1, coordinator_id="old")
        with self.assertRaisesRegex(pygoose.GooseError, "closed"):
            db.sql("SELECT 1")


class LocalFlockTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        default = ROOT / "target" / "debug" / ("goose.exe" if os.name == "nt" else "goose")
        if not default.is_file() and not os.environ.get("GOOSE_BIN"):
            raise unittest.SkipTest("Build the goose CLI to exercise local Flocks")
        cls.binary = os.environ.get("GOOSE_BIN", default)

    def test_unnamed_group_can_be_shared_by_object_only(self):
        with Flock(size=Size(1, "128MiB"), provider=LocalProvisioner(binary=self.binary)) as group:
            with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                pygoose.connect(flock=group.name)
            with pygoose.connect(flock=group) as db:
                self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
            self.assertEqual(group.describe().nodes, 1)
        self.assertEqual(group.describe().nodes, 0)

    def test_local_capacity_and_anonymous_ownership(self):
        provider = LocalProvisioner(binary=self.binary)
        available = compute.sizes(provider=provider)
        if "XS" in available:
            self.assertEqual(provider.resolve("xs", 1), Size(4, "16GiB"))
        with self.assertRaisesRegex(ValueError, "exceeds local capacity"):
            pygoose.connect(size="4XL", max_nodes=100000, provider=provider)
        with self.assertRaisesRegex(ValueError, "Expected a Flock size"):
            pygoose.connect(size="bad", provider=provider)
        with patch.dict(os.environ, GOOSE_BIN=str(self.binary)):
            with pygoose.connect(size=Size(1, "256MiB")) as db:
                self.assertEqual(db.describe().max_nodes, 1)
                self.assertEqual(db.describe().nodes, 0)
                with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                    pygoose.connect(flock=db.name)
                child = db.session()
                self.assertEqual(child.sql("SELECT 42").fetchone(), (42,))
                self.assertEqual(db.describe().nodes, 1)
                self.assertEqual(db.describe().size, Size(1, "256MiB"))
                with db.session() as other:
                    self.assertEqual(other.describe(), child.describe())
                self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
            self.assertEqual(child.describe().state, "Closed")
            with self.assertRaises(pygoose.GooseError):
                child.sql("SELECT 1")
            child.close()

    def test_sized_workers_and_coordinator_get_the_same_limits(self):
        import subprocess
        provider = LocalProvisioner(binary=self.binary, max_local_scan="4MiB")
        size = Size(1, "512MiB")
        try:
            provider.resolve(size, 2)
        except ValueError as error:
            if "exceeds local capacity" in str(error):
                self.skipTest(str(error))
            raise
        with Flock("sized", size=size, max_nodes=2, provider=provider) as pool:
            with patch("subprocess.Popen", wraps=subprocess.Popen) as launched:
                with pygoose.connect(flock=pool) as db:
                    job = db.submit("SELECT sum(x) FROM range(0, 2000000) t(x)")
                    self.assertEqual(job.result().fetchone(), (1999999000000,))
                    self.assertEqual((job.routing_mode, job.needed_workers), ("DistributedCluster", 1))
                commands = [call.args[0] for call in launched.call_args_list]
                self.assertEqual([args[1] for args in commands], ["serve", "worker"])
                self.assertIn("--no-prewarm", commands[0])
                for args in commands:
                    self.assertEqual(args[args.index("--threads") + 1], "1")
                    self.assertEqual(args[args.index("--memory-limit") + 1], "512MiB")
            with pygoose.connect(flock="sized") as another:
                self.assertEqual(another.describe().coordinator_id, job.reference["coordinator_id"])
                self.assertEqual(another.describe().nodes, 2)

    def test_named_and_catalog_routes_share_one_read_only_coordinator(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Path(tmp) / "Goosefile"
            workspace.write_text('mount prod sample "tpch"', encoding="utf-8")
            with LocalFlock("analytics", binary=self.binary, workspace=workspace) as pool:
                with self.assertRaisesRegex(pygoose.GooseError, "already bound"):
                    with LocalFlock("analytics", binary=self.binary):
                        pass
                bindings = {"lake": pool}
                # An untrusted workspace cannot opt into a context-bound Flock by name.
                with pygoose.connect(workspace='mount prod remote "analytics"', compute=bindings) as db:
                    with self.assertRaisesRegex(pygoose.GooseError, "Configure compute"):
                        db.sql("SELECT * FROM prod.region")
                self.assertEqual(pool.status().state, "Suspended")
                with pygoose.connect(workspace='mount prod remote "lake"', compute=bindings) as db:
                    query = "SELECT count(*) FROM prod.region"
                    self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                    self.assertIn('"lake"', db.sql("EXPLAIN PLACEMENT " + query).fetchone()[0])
                    with self.assertRaisesRegex(pygoose.GooseError, "no longer running"):
                        db.resume("lake", 1, coordinator_id="old")
                    self.assertEqual(pool.status().state, "Suspended")
                    job = db.submit(query)
                    self.assertEqual(job.result().fetchall(), [(5,)])
                    ref = job.reference
                with pygoose.connect(flock="analytics") as direct:
                    self.assertEqual(direct.resume(**ref).preview().fetchall(), [(5,)])
                    self.assertEqual(direct.sql("SELECT ? + 1", [41]).fetchone(), (42,))
                    with self.assertRaisesRegex(pygoose.GooseError, "403"):
                        direct.submit("DROP TABLE prod.region")
                    self.assertEqual(pool.status().coordinator_id, ref["coordinator_id"])
                    with self.assertRaisesRegex(pygoose.GooseError, "403"):
                        pool.acquire().provisioning_plan()
                self.assertEqual(pool.status().state, "Running")
            self.assertEqual(pool.status().state, "Closed")
            with self.assertRaisesRegex(pygoose.GooseError, "No compute binding"):
                pygoose.connect(flock="analytics")

    def test_concurrent_cold_queries_share_a_single_pool(self):
        barrier = Barrier(4)
        with LocalFlock("analytics", binary=self.binary) as pool:
            def run(k):
                with pygoose.connect(flock="analytics", compute={"analytics": pool}) as db:
                    barrier.wait(5)
                    job = db.submit("SELECT ?", [k])
                    self.assertEqual(job.result().fetchone(), (k,))
                    return job.reference["coordinator_id"]

            with ThreadPoolExecutor(4) as threads:
                ids = set(threads.map(run, range(4)))
            self.assertEqual(ids, {pool.status().coordinator_id})

    def test_worker_and_coordinator_idle_exit_invalidates_references(self):
        with LocalFlock("analytics", binary=self.binary, idle_secs=1, max_workers=2,
                        max_local_scan="4MiB") as pool, pygoose.connect(flock="analytics") as db:
            job = db.submit("SELECT sum(x) FROM range(0, 34000000) t(x)")
            job.wait(30)
            self.assertEqual(job.result().fetchone(), (577999983000000,))
            self.assertEqual((job.routing_mode, job.needed_workers), ("DistributedCluster", 2))
            ref = job.reference
            deadline = time.monotonic() + 20
            while pool.status().state == "Running" and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertEqual(pool.status().state, "Suspended")
            self.assertEqual(pool.status().workers, 0)
            for awake in (False, True):
                if awake:
                    self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                    self.assertNotEqual(pool.status().coordinator_id, ref["coordinator_id"])
                status = pool.status()
                with self.assertRaisesRegex(pygoose.GooseError, "no longer running"):
                    db.resume(**ref)
                self.assertEqual(pool.status(), status)

    def test_startup_failure_does_not_publish_a_session(self):
        with LocalFlock("analytics", binary=self.binary) as pool, pygoose.connect(flock="analytics") as db:
            with patch("pygoose.flock._launch", side_effect=OSError("test failure")):
                with self.assertRaisesRegex(OSError, "test failure"):
                    db.sql("SELECT 1")
            self.assertEqual(pool.status().state, "Suspended")
            self.assertEqual(db.sql("SELECT 2").fetchone(), (2,))
