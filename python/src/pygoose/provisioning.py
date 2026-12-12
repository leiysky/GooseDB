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

"""Run a worker provider outside the coordinator using its current pool plan."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from threading import Lock
from typing import TYPE_CHECKING, Iterable, Protocol

from ._ffi import GooseError

if TYPE_CHECKING:
    from ._remote import RemoteSession


@dataclass(frozen=True)
class Registration:
    """One coordinator registration. A draining worker can still hold a lease."""

    worker_id: str
    generation: str
    state: str
    releasable: bool


@dataclass(frozen=True)
class ProvisioningPlan:
    """Absolute pool demand and live membership from one coordinator."""

    coordinator_id: str
    desired_workers: int
    min_workers: int
    max_workers: int
    workers: tuple[Registration, ...]

    @classmethod
    def _decode(cls, data: bytes) -> ProvisioningPlan:
        try:
            record = json.loads(data)
            scope = record["coordinator_id"]
            low, target, high = (record[k] for k in ("min_workers", "desired_workers", "max_workers"))
            if (not re.fullmatch(r"[A-Za-z0-9_.:-]+", scope)
                    or any(type(n) is not int for n in (low, target, high))
                    or not 0 <= low <= target <= high or not isinstance(record["workers"], list)):
                raise ValueError
            workers = {}
            for item in record["workers"]:
                worker = Registration(item["worker_id"], item["generation"], item["state"], item["releasable"])
                if (not re.fullmatch(r"[A-Za-z0-9_.-]+", worker.worker_id)
                        or worker.worker_id in workers or not re.fullmatch(r"[0-9]+", worker.generation)
                        or worker.state not in ("Joining", "Healthy", "Draining")
                        or type(worker.releasable) is not bool
                        or (worker.releasable and worker.state != "Draining")):
                    raise ValueError
                workers[worker.worker_id] = worker
            return cls(scope, target, low, high, tuple(workers.values()))
        except (KeyError, TypeError, ValueError):
            raise GooseError("Invalid worker provisioning plan") from None


@dataclass(frozen=True)
class Allocation:
    """One owned resource, including pending starts and asynchronous stops.

    A slot is reusable after termination. Both IDs identify one incarnation.
    """

    slot: int
    worker_id: str
    resource_id: str
    stopping: bool = False


class WorkerProvider(Protocol):
    """Adapter for a backend that runs one worker per resource."""

    def inventory(self, coordinator_id: str) -> Iterable[Allocation]:
        """List only this pool's resources, from creation through termination."""
        ...

    def ensure_worker(self, coordinator_id: str, slot: int) -> None:
        """Idempotently fill this slot with a worker using a fresh unique --id."""
        ...

    def release_worker(self, coordinator_id: str, allocation: Allocation, generation: str) -> None:
        """Stop exactly this incarnation. Missing or already stopping is success."""
        ...


class WorkerController:
    """One serial writer per pool. Poll periodically or wake on a webhook."""

    def __init__(self, session: RemoteSession, provider: WorkerProvider, *, max_workers: int):
        if type(max_workers) is not int or max_workers < 0:
            raise ValueError("Expected a non-negative worker limit")
        self._session = session
        self._provider = provider
        self._limit = max_workers
        self._coordinator_id = None
        self._lock = Lock()

    def reconcile(self) -> ProvisioningPlan:
        """Read a fresh plan on every attempt, including after partial failures."""
        with self._lock:
            plan = self._session.provisioning_plan(coordinator_id=self._coordinator_id)
            if self._coordinator_id is not None and plan.coordinator_id != self._coordinator_id:
                raise GooseError("Worker pool belongs to another coordinator")
            self._coordinator_id = plan.coordinator_id
            self._apply(plan)
            return plan

    def _apply(self, plan: ProvisioningPlan) -> None:
        scope = plan.coordinator_id
        owned = {}
        slots = set()
        resources = set()
        for allocation in self._provider.inventory(scope):
            if (type(allocation.slot) is not int or allocation.slot < 0 or allocation.slot in slots
                    or not isinstance(allocation.worker_id, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", allocation.worker_id)
                    or allocation.worker_id in owned or not isinstance(allocation.resource_id, str)
                    or not allocation.resource_id or allocation.resource_id in resources
                    or type(allocation.stopping) is not bool):
                raise ValueError("Invalid or duplicate worker allocation")
            owned[allocation.worker_id] = allocation
            slots.add(allocation.slot)
            resources.add(allocation.resource_id)

        # Count a booting instance once, even after its registration arrives.
        # Other operators' workers contribute capacity but are never released.
        available = {key for key, item in owned.items() if not item.stopping}
        for worker in plan.workers:
            item = owned.get(worker.worker_id)
            if worker.state == "Draining":
                available.discard(worker.worker_id)
                if worker.releasable and item is not None and not item.stopping:
                    self._provider.release_worker(scope, item, worker.generation)
            elif item is None:
                available.add(worker.worker_id)

        # A stop request does not free a slot. Wait for inventory to confirm it.
        limit = min(plan.max_workers, self._limit)
        room = limit - len(owned.keys() | available)
        needed = max(0, min(room, plan.desired_workers - len(available)))
        slot = 0
        for _ in range(needed):
            while slot in slots:
                slot += 1
            self._provider.ensure_worker(scope, slot)
            slot += 1
