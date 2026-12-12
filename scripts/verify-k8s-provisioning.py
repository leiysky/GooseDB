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

"""Exercise the external worker controller in a temporary local Kubernetes namespace."""

import argparse
import json
import secrets
import select
import subprocess
import sys
import time
from contextlib import contextmanager
from copy import deepcopy
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
MANIFESTS = ROOT / "deploy" / "k8s"
sys.path.insert(0, str(ROOT / "python" / "src"))
import pygoose
from pygoose.provisioning import Allocation, WorkerController


class Cluster:
    def __init__(self, context):
        self.namespace = "goose-test-" + secrets.token_hex(5)
        self.command = ["kubectl", "--context", context]
        server = self.run("config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}",
                          namespaced=False)
        if urlsplit(server).hostname not in ("127.0.0.1", "::1", "localhost"):
            raise SystemExit("Use a local Kubernetes context with a loopback API server")

    def run(self, *args, body=None, timeout=15, namespaced=True):
        scope = ["--namespace", self.namespace] if namespaced else []
        return subprocess.run([*self.command, *scope, *args], check=True, text=True, timeout=timeout,
                              input=json.dumps(body) if body is not None else None,
                              stdout=subprocess.PIPE).stdout

    def manifests(self, name):
        # kubectl prints one JSON document per YAML document.
        data = self.run("create", "--dry-run=client", "-f", MANIFESTS / name, "-o", "json").strip()
        while data:
            obj, end = json.JSONDecoder().raw_decode(data)
            data = data[end:].lstrip()
            if obj["kind"] == "List":
                yield from obj["items"]
            else:
                yield obj

    def create(self, obj):
        self.run("create", "-f", "-", "-o", "name", body=obj)

    @contextmanager
    def forward(self):
        args = [*self.command, "-n", self.namespace, "port-forward", "--address=127.0.0.1",
                "svc/goose-coordinator", ":8080"]
        with subprocess.Popen(args, stdout=subprocess.PIPE, text=True) as proc:
            try:
                if not select.select([proc.stdout], [], [], 15)[0]:
                    raise TimeoutError("Coordinator port forwarding timed out")
                line = proc.stdout.readline()
                if not line.startswith("Forwarding from 127.0.0.1:"):
                    raise RuntimeError(f"Could not forward the coordinator port: {line}")
                yield "http://" + line.split()[2]
            finally:
                proc.terminate()


class PodWorkers:
    """Single writer in an isolated namespace. Reuse slot names, never worker IDs."""

    def __init__(self, cluster, template):
        self.cluster = cluster
        self.template = template

    def inventory(self, coordinator_id):
        selector = f"app=goose-worker,coordinator={coordinator_id}"
        pods = self.cluster.run("get", "pods", "-l", selector, "-o", "json")
        for pod in json.loads(pods)["items"]:
            meta = pod["metadata"]
            if pod["status"]["phase"] in ("Failed", "Succeeded") and not meta.get("deletionTimestamp"):
                raise RuntimeError(f"{meta['name']} exited unexpectedly")
            uid = meta["uid"]
            yield Allocation(int(meta["labels"]["slot"]), uid, uid, bool(meta.get("deletionTimestamp")))

    def ensure_worker(self, coordinator_id, slot):
        pod = deepcopy(self.template)
        pod["metadata"]["name"] = f"goose-worker-{slot}"
        pod["metadata"]["labels"].update(coordinator=coordinator_id, slot=str(slot))
        try:
            self.cluster.create(pod)
        except subprocess.CalledProcessError:
            if not any(a.slot == slot for a in self.inventory(coordinator_id)):
                raise

    def release_worker(self, coordinator_id, allocation, generation):
        name = f"goose-worker-{allocation.slot}"
        path = f"/api/v1/namespaces/{self.cluster.namespace}/pods/{name}"
        # The API server checks the UID atomically, even if the slot was refilled.
        options = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": allocation.resource_id}}
        try:
            self.cluster.run("delete", "--raw", path, "-f", "-", body=options)
        except subprocess.CalledProcessError:
            if allocation in self.inventory(coordinator_id):
                raise

    def check_execution(self, coordinator_id):
        # A request for two workers alone does not prove both did work.
        completed = []
        for worker in self.inventory(coordinator_id):
            log = self.cluster.run("logs", f"goose-worker-{worker.slot}")
            events = (json.loads(line) for line in log.splitlines() if line.startswith("{"))
            completed.append({e["execution_id"] for e in events if e.get("event") == "fragment_finished"
                              and e["worker_id"] == worker.worker_id and e["outcome"] == "completed"})
        if len(completed) != 2 or len(completed[0] & completed[1]) != 2:
            raise RuntimeError("Expected both workers to complete fragments of both queries")


def deploy(cluster, image, token):
    cluster.create({"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "goose-auth"},
                    "stringData": {"token": token, "cluster-token": secrets.token_hex(24)}})
    cluster.run("create", "-f", MANIFESTS / "networkpolicy.yaml")
    for obj in cluster.manifests("coordinator.yaml"):
        if obj["kind"] == "Deployment":
            container = obj["spec"]["template"]["spec"]["containers"][0]
            container.update(image=image, imagePullPolicy="Never")
            container["args"].extend(["--threads", "1", "--max-local-scan", "4MiB",
                                      "--max-workers", "2", "--idle-ttl-secs", "3"])
        cluster.create(obj)
    cluster.run("rollout", "status", "deployment/goose-coordinator", "--timeout=45s", timeout=50)
    (deployment,) = cluster.manifests("worker.yaml")
    pod = deployment["spec"]["template"]
    pod.update(apiVersion="v1", kind="Pod")
    pod["spec"]["restartPolicy"] = "Never"
    container = pod["spec"]["containers"][0]
    container.update(image=image, imagePullPolicy="Never")
    # Unlike replica scaling, this controller only releases an already
    # drained UID. Keep the normal SIGTERM grace period without sleeping.
    if container.get("lifecycle", {}).get("preStop") == {"exec": {"command": ["/bin/sh", "-c", "sleep 5"]}}:
        del container["lifecycle"]["preStop"]
    container["args"][container["args"].index("--id") + 1] = "$(POD_UID)"
    container["env"].append({"name": "POD_UID", "valueFrom": {"fieldRef": {"fieldPath": "metadata.uid"}}})
    return PodWorkers(cluster, pod)


def exercise(db, workers):
    controller = WorkerController(db, workers, max_workers=2)
    scope = controller.reconcile().coordinator_id

    def healthy_ids():
        return {w.worker_id for w in controller.reconcile().workers if w.state == "Healthy"}

    def check_idle():
        if db.sql("SELECT 1").fetchall() != [(1,)] or controller.reconcile().desired_workers != 0:
            raise RuntimeError("Expected a small query to run without requesting capacity")
        if workers.cluster.run("get", "pods", "-l", "app=goose-worker", "-o", "name").strip():
            raise RuntimeError("Expected an empty worker pool")

    check_idle()
    previous = set()
    n = 34_000_000  # Just over one worker's 256 MiB scan target.
    for cycle in (1, 2):
        for reason in ("pool_lease", "warm_lease"):
            job = db.submit(f"SELECT SUM(x) FROM range(0, {n}) t(x)")
            if reason == "pool_lease":
                deadline = time.monotonic() + 10
                while controller.reconcile().desired_workers != 2:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Expected a request for two workers")
                    time.sleep(0.1)
                current = {a.worker_id for a in workers.inventory(scope)}
                if len(current) != 2 or current & previous:
                    raise RuntimeError("Expected two fresh pod UIDs")
                # Re-read inventory while pods start. A failed boot should
                # surface before the coordinator's provisioning timeout.
                deadline = time.monotonic() + 60
                while healthy_ids() != current:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Worker pods did not register")
                    time.sleep(0.2)
            job.wait(65)
            print(f"cycle={cycle} {job.routing_mode} {job.routing_reason} workers={job.needed_workers} "
                  f"elapsed_ms={job.elapsed_ms} pool_wait_ms={job.pool_wait_ms} provisioning_ms={job.provisioning_ms}")
            if job.result().fetchall() != [(n * (n - 1) // 2,)]:
                raise RuntimeError("Unexpected aggregate")
            if (job.routing_mode, job.routing_reason, job.needed_workers) != ("DistributedCluster", reason, 2):
                raise RuntimeError(f"Expected a distributed query with {reason}")
            if healthy_ids() != current:
                raise RuntimeError("Expected the same two registered pod UIDs")
        start = time.monotonic()
        workers.check_execution(scope)
        print(f"cycle={cycle} both workers completed both queries", flush=True)
        previous = current
        while list(workers.inventory(scope)):
            if time.monotonic() - start > 60:
                raise TimeoutError("Worker pods did not terminate")
            controller.reconcile()
            time.sleep(0.25)
        print(f"cycle={cycle} worker_pods=0 idle_to_zero_s={time.monotonic() - start:.2f}")
        check_idle()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True, help="Local kubectl context with a loopback API server")
    parser.add_argument("--image", default="goose:local", help="Image already loaded into the local cluster")
    args = parser.parse_args()
    cluster = Cluster(args.context)
    token = secrets.token_hex(24)
    print(f"context={args.context} namespace={cluster.namespace} image={args.image}", flush=True)
    cluster.run("create", "namespace", cluster.namespace, namespaced=False)
    try:
        workers = deploy(cluster, args.image, token)
        with cluster.forward() as url, pygoose.connect(url, token=token) as db:
            exercise(db, workers)
    except Exception:
        print(cluster.run("get", "pods", "-o", "wide"), file=sys.stderr)
        print(cluster.run("get", "events", "--field-selector=type=Warning"), file=sys.stderr)
        print(cluster.run("logs", "-l", "app=goose-worker", "--tail=10", "--ignore-errors"), file=sys.stderr)
        raise
    finally:
        print(cluster.run("delete", "namespace", cluster.namespace, "--timeout=90s",
                          timeout=100, namespaced=False).strip())


if __name__ == "__main__":
    main()
