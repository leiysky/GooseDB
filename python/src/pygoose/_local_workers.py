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

"""Local process adapter shared by Flocks and the standalone worker controller."""

import os
import secrets
import subprocess

from .provisioning import Allocation


def node_args(size):
    """Apply identical execution limits to every sized node, including the coordinator."""
    return ["--threads", str(size.cpu), "--memory-limit", size.memory]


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

    def __init__(self, binary, url, directory, cluster_token_file=None, *, quiet=False, size=None):
        self.binary = binary
        self.url = url
        self.directory = directory
        self.cluster_token_file = cluster_token_file
        self.quiet = quiet
        self.size = size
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
                "--direct-bind", "127.0.0.1:0"]
        args.extend(node_args(self.size) if self.size is not None else ["--threads", "2"])
        if self.cluster_token_file:
            args.extend(["--cluster-token-file", self.cluster_token_file])
        # Do not give workers the controller's client token or host credentials.
        child = subprocess.Popen(args, cwd=self.directory, stdin=subprocess.DEVNULL,
                                 stdout=subprocess.DEVNULL if self.quiet else None,
                                 stderr=subprocess.DEVNULL if self.quiet else None,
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
