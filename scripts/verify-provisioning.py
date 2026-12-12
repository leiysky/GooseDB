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

"""Exercise scale-out, warm reuse and scale-in on loopback with real goose processes."""

import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python" / "src"))
import pygoose
from pygoose._local_workers import LocalWorkers, stop
from pygoose.provisioning import WorkerController


def main():
    binary = Path(os.environ.get("GOOSE_BIN", ROOT / "target/debug/goose")).resolve()
    if not binary.is_file():
        raise SystemExit("Build goose with 'cargo build --bin goose' or set GOOSE_BIN")
    key = secrets.token_hex(24)
    events = []

    class Webhook(BaseHTTPRequestHandler):
        def do_POST(self):
            if self.headers.get("Authorization") != "Bearer " + key:
                self.send_error(403)
                return
            events.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *args):
            pass

    with tempfile.TemporaryDirectory() as tmp, HTTPServer(("127.0.0.1", 0), Webhook) as hook, ExitStack() as stack:
        hook.timeout = 0.2
        root = Path(tmp)
        token = secrets.token_hex(24)
        for name, credential in (("client", token), ("cluster", secrets.token_hex(24))):
            path = root / name
            path.touch(mode=0o600)
            path.write_text(credential, encoding="utf-8")
        env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
        env["HOME"] = tmp

        def launch(*args, extra=None):
            proc = subprocess.Popen([binary, *args, "--cluster-token-file", "cluster"],
                                    env={**env, **(extra or {})}, cwd=tmp, stdin=subprocess.DEVNULL)
            stack.callback(stop, proc)
            return proc

        coordinator = launch("serve", "--http", "127.0.0.1:0", "--no-config", "--token-file", "client",
                             "--threads", "1", "--memory-limit", "512MiB", "--max-local-scan", "4MiB",
                             "--min-workers", "0", "--max-workers", "2", "--idle-ttl-secs", "2",
                             "--provisioner", "webhook", "--provisioner-webhook",
                             f"http://127.0.0.1:{hook.server_port}", extra={"GOOSE_PROVISIONER_WEBHOOK_TOKEN": key})

        def receive():
            deadline = time.monotonic() + 15
            while not events:
                if coordinator.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("No desired pool state received from coordinator")
                hook.handle_request()
            state = events.pop()
            print("Desired workers", state["desired_workers"], "drain", state["drain_worker_ids"], flush=True)
            return state

        first = receive()
        url = first["coordinator_http_url"]
        if first["desired_workers"] != 0 or not re.fullmatch(r"http://127\.0\.0\.1:\d+", url):
            raise RuntimeError("Expected an idle loopback coordinator")
        workers = LocalWorkers(binary, url, tmp, root / "cluster")
        stack.callback(workers.close)
        with pygoose.connect(url, token=token) as db:
            controller = WorkerController(db, workers, max_workers=2)
            if controller.reconcile().desired_workers != 0 or workers.children:
                raise RuntimeError("An idle coordinator should not start workers")
            # The default target is 256 MiB per worker. 34M Int64 values need two.
            n = 34_000_000
            sql = f"SELECT SUM(x) FROM range(0, {n}) t(x)"
            for phase, reason in (("cold", "pool_lease"), ("warm", "warm_lease")):
                job = db.submit(sql)
                if phase == "cold":
                    desired = receive()
                    if desired["desired_workers"] != 2:
                        raise RuntimeError("Expected a request for two workers")
                    controller.reconcile()
                    first_ids = {a.worker_id for a, _ in workers.children.values()}
                    controller.reconcile()
                    if len(first_ids) != 2 or {a.worker_id for a, _ in workers.children.values()} != first_ids:
                        raise RuntimeError("Replaying demand must reuse the two pending workers")
                job.wait(30)
                print(phase, job.routing_mode, job.routing_reason, "workers", job.needed_workers,
                      "pool wait (ms)", job.pool_wait_ms, "provisioning (ms)", job.provisioning_ms, flush=True)
                if job.result().fetchall() != [(n * (n - 1) // 2,)]:
                    raise RuntimeError("Unexpected aggregate")
                if (job.routing_mode, job.routing_reason, job.needed_workers) != ("DistributedCluster", reason, 2):
                    raise RuntimeError(f"Unexpected {phase} routing")
            deadline = time.monotonic() + 20
            while workers.children:
                if time.monotonic() > deadline:
                    raise RuntimeError("Workers did not drain")
                # Webhooks wake the controller. Poll even without a notification
                # because the final lease can end without a change in demand.
                hook.handle_request()
                controller.reconcile()
            if controller.reconcile().desired_workers != 0 or db.sql("SELECT 1").fetchall() != [(1,)]:
                raise RuntimeError("Expected an idle coordinator after draining workers")
            print("Pool returned to zero. Coordinator still serves small queries.")


if __name__ == "__main__":
    main()
