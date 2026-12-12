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
from threading import Lock
from typing import Callable, Protocol, runtime_checkable

from ._ffi import GooseError
from ._remote import RemoteSession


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
