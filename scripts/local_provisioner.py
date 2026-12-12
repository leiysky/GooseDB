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
import signal
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from threading import Event

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python" / "src"))
import pygoose
from pygoose._local_workers import LocalWorkers
from pygoose.provisioning import WorkerController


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
