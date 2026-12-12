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

"""Ephemeral compute groups and a local process provisioner."""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import queue
import re
import secrets
import shutil
import subprocess
import tempfile
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from threading import Event, Lock, Thread
from typing import Protocol

from ._ffi import GooseError
from ._local_workers import LocalWorkers, node_args, stop
from ._remote import RemoteSession
from .compute import _flocks
from .provisioning import WorkerController


@dataclass(frozen=True)
class Size:
    """Execution threads and memory per node."""

    cpu: int
    memory: str

    def __post_init__(self):
        if (type(self.cpu) is not int or self.cpu < 1 or not isinstance(self.memory, str)
                or not re.fullmatch(r"[1-9][0-9]*(?:[KMGT]i?)?B?", self.memory, re.I)):
            raise ValueError("Expected a positive CPU count and memory such as 4GiB")


@dataclass(frozen=True)
class FlockSpec:
    name: str
    size: Size | None
    max_nodes: int
    idle_secs: int


@dataclass(frozen=True)
class FlockStatus:
    name: str
    state: str
    coordinator_id: str | None
    workers: int
    size: Size | None
    max_nodes: int

    @property
    def nodes(self):
        return self.workers + int(self.coordinator_id is not None)


class RunningFlock(Protocol):
    """One incarnation owned by the caller, with a query-only session."""

    coordinator_id: str
    reader: RemoteSession
    workers: int

    def is_running(self) -> bool: ...
    def close(self) -> None: ...


class Provisioner(Protocol):
    """Resolve local or hosted capacity before allocating any compute."""

    def sizes(self) -> dict[str, Size]: ...
    def resolve(self, size: str | Size, max_nodes: int) -> Size: ...
    def start(self, spec: FlockSpec) -> RunningFlock: ...


def _size(record):
    n = record["memory_bytes"]
    for suffix, shift in (("TiB", 40), ("GiB", 30), ("MiB", 20), ("KiB", 10), ("B", 0)):
        if n % (1 << shift) == 0:
            return Size(record["cpu"], f"{n >> shift}{suffix}")


class LocalProvisioner:
    """Use the matching CLI for both host capacity checks and process startup."""

    def __init__(self, *, binary=None, workspace=None, max_local_scan=None):
        executable = binary or os.environ.get("GOOSE_BIN") or shutil.which("goose")
        if not executable:
            raise GooseError("Set GOOSE_BIN or install the goose CLI to start a local Flock")
        self.binary = Path(executable).resolve(strict=True)
        self.workspace = Path(workspace).resolve(strict=True) if workspace is not None else None
        self.max_local_scan = max_local_scan

    def _inspect(self, *args):
        result = subprocess.run([self.binary, "config", "sizes", "--json", *args],
                                capture_output=True, text=True, timeout=10)
        if result.returncode:
            raise ValueError(result.stderr.strip() or "Cannot resolve local Flock size")
        return json.loads(result.stdout)

    def sizes(self):
        rows = self._inspect()["sizes"]
        return {name: _size(rows[name]) for name in sorted(rows, key=lambda k: rows[k]["cpu"])}

    def resolve(self, size, max_nodes):
        value = f"{size.cpu}:{size.memory}" if isinstance(size, Size) else size
        if self.max_local_scan is not None and max_nodes == 1:
            raise ValueError("max_local_scan requires workers")
        return _size(self._inspect(f"--size={value}", "--max-nodes", str(max_nodes))["resolved"]["size"])

    def start(self, spec):
        return _Pool(self, spec)


def _credentials(directory):
    # The coordinator gets hashes. Only the operator sees the plan token.
    reader, admin = secrets.token_hex(32), secrets.token_hex(32)
    config = directory / "server.toml"
    entries = []
    for role, token, scope in (("reader", reader, "query:read"), ("operator", admin, "cluster:admin")):
        digest = hashlib.sha256(token.encode()).hexdigest()
        entries.append(f'[[auth.tokens]]\nsubject="{role}"\ntenant="local"\nsha256="{digest}"\nscopes=["{scope}"]\n')
    config.write_text("".join(entries), encoding="utf-8")
    cluster = directory / "cluster"
    cluster.touch(mode=0o600)
    cluster.write_text(secrets.token_hex(32), encoding="ascii")
    return config, cluster, reader, admin


def _launch(stack, args, directory):
    # Let the OS choose a free port. Continue draining stderr after readiness.
    env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
    proc = subprocess.Popen(args, cwd=directory, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True, errors="replace")
    ready = queue.Queue()

    def drain():
        for line in proc.stderr:
            match = re.fullmatch(r"Console & HTTP API\s*:\s*(http://127\.0\.0\.1:\d+)/", line.strip())
            if match:
                ready.put(match[1])
        ready.put(None)

    reader = Thread(target=drain, daemon=True)
    stack.callback(proc.stderr.close)
    stack.callback(lambda: reader.join() if reader.ident is not None else None)
    stack.callback(stop, proc)
    reader.start()
    try:
        url = ready.get(timeout=15)
    except queue.Empty:
        raise GooseError("Timed out starting the local coordinator") from None
    if not url:
        raise GooseError("Local coordinator exited during startup. Check the server workspace and options.")
    return proc, url


class _Pool:
    """One coordinator incarnation. The monitor owns cleanup even during idle exit."""

    def __init__(self, provider, spec):
        max_workers = spec.max_nodes - 1
        self.stop = Event()
        self.error = None
        self.workers = 0
        with ExitStack() as resources:
            directory = Path(resources.enter_context(tempfile.TemporaryDirectory(prefix="goose-flock-")))
            config, cluster, token, admin = _credentials(directory)
            args = [provider.binary, "serve", "--config", config, "--cluster-token-file", cluster,
                    "--scratch-dir", directory / "scratch",
                    "--http", "127.0.0.1:0", "--min-workers", "0", "--max-workers", str(max_workers),
                    "--idle-ttl-secs", str(spec.idle_secs), "--idle-exit-secs", str(spec.idle_secs)]
            if spec.size is not None:
                args.extend(["--no-prewarm", *node_args(spec.size)])
            if provider.workspace is not None:
                args.extend(["-w", provider.workspace])
            if provider.max_local_scan is not None:
                args.extend(["--max-local-scan", provider.max_local_scan])
            self.proc, url = _launch(resources, args, directory)
            workers = LocalWorkers(provider.binary, url, directory, cluster, quiet=True, size=spec.size)
            resources.callback(workers.close)
            operator = resources.enter_context(RemoteSession(url, token=admin, timeout=3))
            self.reader = resources.enter_context(RemoteSession(url, token=token))
            controller = WorkerController(operator, workers, max_workers=max_workers)
            self.coordinator_id = controller.reconcile().coordinator_id
            owner = resources.pop_all()
            try:
                scaling = controller if max_workers else None
                self.monitor = Thread(target=self._monitor, args=(owner, scaling, workers),
                                      name=f"goose-{spec.name}", daemon=True)
                self.monitor.start()
            except BaseException:
                owner.close()
                raise

    def _monitor(self, resources, controller, workers):
        with resources:
            while not self.stop.wait(0.1) and self.proc.poll() is None:
                if controller is None:
                    continue
                try:
                    controller.reconcile()
                    self.workers = len(workers.children)
                except (ConnectionError, TimeoutError, http.client.HTTPException):
                    # A missed poll says nothing about demand. Keep the pool and
                    # read a fresh plan unless the coordinator has exited.
                    continue
                except Exception as exc:
                    self.error = exc
                    return

    def is_running(self):
        if self.error:
            raise GooseError("Local worker controller failed") from self.error
        return self.proc.poll() is None and self.monitor.is_alive()

    def close(self):
        self.stop.set()
        self.monitor.join()


def _validate_options(name, max_nodes, idle_secs):
    if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,62}", name):
        raise ValueError("Expected a lowercase Flock name")
    if type(max_nodes) is not int or max_nodes < 1 or type(idle_secs) is not int or idle_secs < 1:
        raise ValueError("Expected positive max_nodes and idle_secs")


class Flock:
    """Own one lazy compute group. A named context can serve many sessions."""

    def __init__(self, name: str | None = None, *, size: str | Size, max_nodes: int = 1,
                 provider: Provisioner | None = None, idle_secs: int = 60):
        label = "anonymous-" + secrets.token_hex(8) if name is None else name
        _validate_options(label, max_nodes, idle_secs)
        if not (isinstance(size, Size) or isinstance(size, str) and size.strip()):
            raise ValueError("Expected a Size or a size name")
        provider = LocalProvisioner() if provider is None else provider
        resolved = provider.resolve(size, max_nodes)
        if not isinstance(resolved, Size):
            raise TypeError("Provisioner.resolve must return a Size")
        self._configure(provider, FlockSpec(label, resolved, max_nodes, idle_secs), named=name is not None)

    def _configure(self, provider, spec, *, named):
        self.provider, self.spec = provider, spec
        self._named = named
        self._lock = Lock()
        self._binding = self._pool = None
        self._closed = False
        self._active = False

    @property
    def name(self):
        return self.spec.name

    def __enter__(self):
        with self._lock:
            if self._closed or self._active or (self._named and self.name in _flocks.get()):
                raise GooseError(f"Flock {self.name!r} is closed or already bound")
            if self._named:
                self._binding = _flocks.set({**_flocks.get(), self.name: self})
            self._active = True
        return self

    def __exit__(self, *args):
        if self._binding is not None:
            _flocks.reset(self._binding)
            self._binding = None
        self.close()

    def _release(self):
        pool, self._pool = self._pool, None
        if pool is not None:
            pool.close()

    def _current(self):
        if self._pool is not None:
            try:
                running = self._pool.is_running()
            except Exception:
                self._release()
                raise
            if not running:
                self._release()
        return self._pool

    def describe(self) -> FlockStatus:
        with self._lock:
            pool = self._current()
            state = "Running" if pool else "Closed" if self._closed else "Suspended"
            return FlockStatus(self.name, state, pool.coordinator_id if pool else None,
                               pool.workers if pool else 0, self.spec.size, self.spec.max_nodes)

    status = describe

    def acquire(self):
        with self._lock:
            if self._closed or not self._active:
                raise GooseError("Use Flock inside its context")
            if self._current() is None:
                self._pool = self.provider.start(self.spec)
            return self._pool.reader

    def attach(self, coordinator_id):
        with self._lock:
            pool = self._current()
            if not pool or pool.coordinator_id != coordinator_id:
                raise GooseError("Original Flock coordinator is no longer running")
            return pool.reader

    def close(self):
        with self._lock:
            self._closed = True
            self._release()


class LocalFlock(Flock):
    """Local convenience constructor, including the original unsized API."""

    def __init__(self, name, *, size=None, max_nodes=None, workspace=None, binary=None,
                 max_workers=None, idle_secs=60, max_local_scan=None):
        if max_workers is not None:
            if max_nodes is not None or type(max_workers) is not int or max_workers < 0:
                raise ValueError("Use max_nodes or a nonnegative max_workers")
            max_nodes = max_workers + 1
        if max_nodes is None:
            max_nodes = 1
        if max_local_scan is not None and max_nodes == 1:
            raise ValueError("max_local_scan requires workers")
        _validate_options(name, max_nodes, idle_secs)
        provider = LocalProvisioner(binary=binary, workspace=workspace, max_local_scan=max_local_scan)
        if size is None:
            self._configure(provider, FlockSpec(name, None, max_nodes, idle_secs), named=True)
        else:
            super().__init__(name, size=size, max_nodes=max_nodes, provider=provider, idle_secs=idle_secs)
        self.max_workers = max_nodes - 1
        self.binary, self.workspace = provider.binary, provider.workspace
        self.idle_secs, self.max_local_scan = idle_secs, max_local_scan
