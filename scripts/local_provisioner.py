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

"""A single-host example of the external worker provider contract."""

import argparse
import os
import secrets
import signal
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from threading import Event

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python" / "src"))
import pygoose
from pygoose.provisioning import Allocation, WorkerController


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=30)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class LocalWorkers:
    """Supervise only children launched by this process, one per pool slot."""

    def __init__(self, binary, url, directory, cluster_token_file=None):
        self.binary = binary
        self.url = url
        self.directory = directory
        self.cluster_token_file = cluster_token_file
        self.children = {}

    def inventory(self, coordinator_id):
        for (owner, _), (allocation, child) in self.children.items():
            if owner == coordinator_id:
                if child.poll() is not None:
                    raise RuntimeError(f"{allocation.worker_id} exited unexpectedly ({child.returncode})")
                yield allocation

    def ensure_worker(self, coordinator_id, slot):
        key = coordinator_id, slot
        if key in self.children:
            return
        worker_id = "local-" + secrets.token_hex(8)
        args = [self.binary, "worker", "--id", worker_id, "--join", self.url,
                "--threads", "2", "--direct-bind", "127.0.0.1:0"]
        if self.cluster_token_file:
            args.extend(["--cluster-token-file", self.cluster_token_file])
        # Do not give workers the controller's client token or host credentials.
        child = subprocess.Popen(args, cwd=self.directory, stdin=subprocess.DEVNULL,
                                 env={"HOME": str(self.directory), "PATH": os.defpath, "RUST_LOG": "warn"})
        self.children[key] = Allocation(slot, worker_id, str(child.pid)), child

    def release_worker(self, coordinator_id, allocation, generation):
        key = coordinator_id, allocation.slot
        record = self.children.get(key)
        if record is None or record[0] != allocation:
            return
        stop(record[1])
        del self.children[key]
        if record[1].returncode != 0:
            raise RuntimeError(f"{allocation.worker_id} failed to drain cleanly")

    def close(self):
        for _, child in self.children.values():
            stop(child)
        self.children.clear()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8080, type=int)
    parser.add_argument("--max-workers", default=2, type=int)
    args = parser.parse_args()
    binary = Path(os.environ.get("GOOSE_BIN", ROOT / "target/debug/goose")).resolve()
    if not binary.is_file():
        parser.error("Build goose with 'cargo build --bin goose' or set GOOSE_BIN")
    url = f"http://127.0.0.1:{args.port}"
    cluster_file = os.environ.get("GOOSE_CLUSTER_TOKEN_FILE")
    if cluster_file:
        cluster_file = Path(cluster_file).resolve(strict=True)

    stopping = Event()

    def shutdown(*_):
        stopping.set()

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)
    with ExitStack() as stack:
        directory = stack.enter_context(tempfile.TemporaryDirectory())
        workers = LocalWorkers(binary, url, directory, cluster_file)
        stack.callback(workers.close)
        db = stack.enter_context(pygoose.connect(url, token=os.environ.get("GOOSE_TOKEN")))
        controller = WorkerController(db, workers, max_workers=args.max_workers)
        previous = None
        while not stopping.is_set():
            plan = controller.reconcile()
            healthy = sum(w.state == "Healthy" for w in plan.workers)
            status = (plan.desired_workers, healthy, len(workers.children))
            if status != previous:
                print("Desired %d, healthy %d, local processes %d" % status, flush=True)
                previous = status
            stopping.wait(0.5)


if __name__ == "__main__":
    main()
