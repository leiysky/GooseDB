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

"""Provider contract tests without a cluster, cloud SDK or native library."""

import json
import os
import sys
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from pygoose import GooseError
from pygoose.provisioning import Allocation, ProvisioningPlan, Registration, WorkerController, WorkerProvider


class ProvisioningTest(unittest.TestCase):
    def setUp(self):
        self.db = Mock()
        self.provider = Mock(spec=WorkerProvider)
        self.controller = WorkerController(self.db, self.provider, max_workers=3)
        self.plan = ProvisioningPlan("east", 2, 0, 3, ())
        self.db.provisioning_plan.return_value = self.plan
        self.a = Allocation(0, "a", "instance-1")
        self.b = Allocation(1, "b", "instance-2")
        self.provider.inventory.return_value = [self.a, self.b]

    def test_booting_and_registered_workers_are_counted_once(self):
        self.controller.reconcile()
        self.provider.ensure_worker.assert_not_called()
        self.db.provisioning_plan.return_value = replace(
            self.plan, desired_workers=3, workers=(Registration("a", "42", "Healthy", False),))
        self.controller.reconcile()
        self.provider.ensure_worker.assert_called_once_with("east", 2)
        self.db.provisioning_plan.assert_called_with(coordinator_id="east")

    def test_other_operators_workers_and_both_caps(self):
        self.provider.inventory.return_value = []
        self.db.provisioning_plan.return_value = replace(
            self.plan, desired_workers=10, max_workers=10,
            workers=(Registration("external", "1", "Joining", False),
                     Registration("other", "2", "Healthy", False),
                     Registration("old", "3", "Draining", True)))
        self.controller.reconcile()
        self.provider.ensure_worker.assert_called_once_with("east", 0)
        self.provider.release_worker.assert_not_called()
        self.db.provisioning_plan.return_value = replace(self.plan, max_workers=2)
        self.provider.inventory.return_value = [self.a, replace(self.b, stopping=True)]
        self.controller.reconcile()
        self.assertEqual(self.provider.ensure_worker.call_count, 1)

    def test_lost_create_reply_reuses_slot_even_if_inventory_lags(self):
        self.provider.inventory.return_value = []
        launched = set()

        def launch(scope, slot):
            if (scope, slot) not in launched:
                launched.add((scope, slot))
                if slot == 1:
                    raise TimeoutError

        self.provider.ensure_worker.side_effect = launch
        with self.assertRaises(TimeoutError):
            self.controller.reconcile()
        self.controller.reconcile()
        self.assertEqual(launched, {("east", 0), ("east", 1)})
        self.assertEqual(self.db.provisioning_plan.call_count, 2)
        self.assertEqual(self.provider.ensure_worker.call_count, 4)

    def test_release_only_exact_drained_incarnation(self):
        self.db.provisioning_plan.return_value = replace(
            self.plan, desired_workers=0,
            workers=(Registration("a", "5", "Draining", False),
                     Registration("b", "6", "Draining", True)))
        self.controller.reconcile()
        self.provider.release_worker.assert_called_once_with("east", self.b, "6")
        for replacement in (replace(self.b, stopping=True), Allocation(1, "c", "instance-3")):
            self.provider.inventory.return_value = [self.a, replacement]
            self.controller.reconcile()
        self.assertEqual(self.provider.release_worker.call_count, 1)
        self.provider.ensure_worker.assert_not_called()

    def test_missing_plan_or_inventory_is_not_zero_capacity(self):
        self.db.provisioning_plan.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.controller.reconcile()
        self.provider.inventory.assert_not_called()
        self.db.provisioning_plan.side_effect = None
        self.provider.inventory.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.controller.reconcile()
        self.provider.ensure_worker.assert_not_called()
        self.provider.release_worker.assert_not_called()

    def test_duplicate_ownership_is_rejected_before_mutation(self):
        for bad in (replace(self.b, slot=0), replace(self.b, worker_id="a"),
                    replace(self.b, resource_id="instance-1")):
            self.provider.inventory.return_value = [self.a, bad]
            with self.assertRaises(ValueError):
                self.controller.reconcile()
        self.provider.ensure_worker.assert_not_called()
        self.provider.release_worker.assert_not_called()

    def test_invalid_plans_fail_closed(self):
        worker = {"worker_id": "a", "generation": "7", "state": "Healthy", "releasable": False}
        valid = {"coordinator_id": "east", "desired_workers": 1, "min_workers": 0,
                 "max_workers": 2, "workers": [worker]}
        for patch in ({"desired_workers": True}, {"min_workers": 2}, {"max_workers": 0},
                      {"workers": [worker, worker]}, {"workers": [dict(worker, releasable=True)]},
                      {"workers": [dict(worker, state="Unknown")]}, {"workers": [dict(worker, generation=7)]}):
            with self.assertRaises(GooseError):
                ProvisioningPlan._decode(json.dumps({**valid, **patch}).encode())
