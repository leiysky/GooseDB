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

"""Resolve a named compute target after placement, independently of worker scaling."""

from __future__ import annotations

from contextlib import AbstractContextManager, ExitStack
from contextvars import ContextVar
from threading import Lock
from typing import Callable, Protocol, runtime_checkable

from ._cursor import Cursor
from ._ffi import GooseError
from ._params import prepare
from ._remote import RemoteSession, _validate_job_reference

# Only an explicit connect(flock=...) consults the caller's context. A Goosefile
# cannot discover these bindings, even when an alias happens to match.
_flocks = ContextVar("pygoose_flocks", default={})


def sizes(*, provider=None):
    """List available single-node sizes without starting a Flock."""
    if provider is None:
        from .flock import LocalProvisioner
        provider = LocalProvisioner()
    return provider.sizes()


@runtime_checkable
class ComputeProvider(Protocol):
    """Trusted client-side routing for one named compute target.

    The provider owns its resources. Each operation uses a child of the
    returned session so a workspace overlay cannot affect the next query.
    """

    def acquire(self) -> RemoteSession:
        """Find or start a coordinator for new work."""
        ...

    def attach(self, coordinator_id: str) -> RemoteSession:
        """Find the original coordinator without provisioning a replacement."""
        ...


class OnDemandCompute:
    """Own one lazy coordinator across client sessions until explicitly closed.

    The factory returns a context manager yielding a ready RemoteSession.
    Use a custom ComputeProvider for a fleet or cross-process discovery.
    """

    def __init__(self, start: Callable[[], AbstractContextManager[RemoteSession]]):
        self._start = start
        self._lock = Lock()
        self._resources = ExitStack()
        self._remote = None
        self._closed = False

    def __enter__(self) -> OnDemandCompute:
        with self._lock:
            self._check_open()
            return self

    def __exit__(self, *args) -> None:
        self.close()

    def _check_open(self):
        if self._closed:
            raise GooseError("Compute provider is closed")

    def acquire(self) -> RemoteSession:
        # Serialize cold starts across databases sharing this provider. Only
        # publish the session after the factory has finished successfully.
        with self._lock:
            self._check_open()
            if self._remote is None:
                with ExitStack() as resources:
                    remote = resources.enter_context(self._start())
                    if not isinstance(remote, RemoteSession):
                        raise TypeError("Compute factory must yield a RemoteSession")
                    self._resources = resources.pop_all()
                    self._remote = remote
            return self._remote

    def attach(self, coordinator_id: str) -> RemoteSession:
        with self._lock:
            self._check_open()
            if self._remote is None:
                raise GooseError("No running coordinator for this job")
            # The Jobs API validates the requested ID on this sole endpoint.
            return self._remote

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._remote = None
        self._resources.close()


def _connection(target, name, *, coordinator_id=None) -> RemoteSession:
    if isinstance(target, str):
        return RemoteSession(target)
    if isinstance(target, RemoteSession):
        return target.session()
    if isinstance(target, ComputeProvider):
        remote = target.acquire() if coordinator_id is None else target.attach(coordinator_id)
        if not isinstance(remote, RemoteSession):
            raise TypeError("Compute provider must return a RemoteSession")
        return remote.session()
    raise GooseError(f"Configure compute {name!r} with a coordinator URL, RemoteSession or ComputeProvider")


class FlockSession:
    """Route every statement to one trusted binding, including catalog-free SQL."""

    def __init__(self, flock, compute=None):
        if isinstance(flock, str):
            if not flock.strip():
                raise ValueError("Expected a non-empty Flock name")
            bindings = _flocks.get() if compute is None else compute
            if flock not in bindings:
                raise GooseError(f"No compute binding for Flock {flock!r}")
            self.name, self._target = flock, bindings[flock]
        else:
            from .flock import Flock

            if not isinstance(flock, Flock):
                raise ValueError("Expected a Flock or a non-empty Flock name")
            if compute is not None:
                raise ValueError("A Flock object already specifies its compute binding")
            self.name, self._target = flock.name, flock
        self._resources = ExitStack()
        self._closed = False
        self._last_job = None

    @classmethod
    def _temporary(cls, size, max_nodes, provider):
        """Only the connection that creates a group owns its lifetime."""
        from .flock import Flock

        group = Flock(size=size, max_nodes=1 if max_nodes is None else max_nodes, provider=provider)
        owner = cls(group)
        owner._resources.enter_context(group)
        return owner

    def _check_open(self):
        if self._closed:
            raise GooseError("Flock session is closed")

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self._closed = True
        self._resources.close()

    def describe(self):
        self._check_open()
        from .flock import Flock

        if not isinstance(self._target, Flock):
            raise GooseError("This compute binding has no Flock description")
        return self._target.describe()

    def session(self):
        self._check_open()
        return FlockSession(self.name, {self.name: self._target})

    def _submit(self, sql, params, mode, *, stream):
        self._check_open()
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("Expected a SQL statement")
        sql, params = prepare(sql, params, remote=True)
        remote = _connection(self._target, self.name)
        self._last_job = remote._submit_prepared(sql, params, mode, stream=stream)
        return self._last_job

    def submit(self, sql, params=None, *, stage_execution_mode=None):
        return self._submit(sql, params, stage_execution_mode, stream=False)

    def sql(self, sql, params=None, *, stage_execution_mode=None):
        return self._submit(sql, params, stage_execution_mode, stream=True).result()

    execute = sql

    def resume(self, job_id, *, coordinator_id):
        self._check_open()
        _validate_job_reference(job_id, coordinator_id)
        remote = _connection(self._target, self.name, coordinator_id=coordinator_id)
        self._last_job = remote.resume(job_id, coordinator_id=coordinator_id)
        return self._last_job

    def cursor(self):
        return Cursor(self)

    def cancel(self):
        if self._last_job:
            self._last_job.cancel()

    def progress(self):
        return self._last_job.progress() if self._last_job else {"phase": "idle"}
