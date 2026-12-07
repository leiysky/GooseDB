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

"""Row-level value and float-tolerance parity checker for paired engine runs."""

import math
from decimal import Decimal
from typing import Any


def _to_number(v: Any) -> float | None:
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        return float(v)
    if isinstance(v, Decimal):
        return float(v)
    return None


def compare(expected: list[Any], actual: list[Any]) -> float:
    """Raises ValueError if two result sets differ; returns worst float delta."""
    if len(expected) != len(actual):
        raise ValueError(f"rows differ: {len(expected)} vs {len(actual)}")
    worst = 0.0
    for i, (a, b) in enumerate(zip(expected, actual)):
        if len(a) != len(b):
            raise ValueError(f"row {i}: width differs ({len(a)} vs {len(b)})")
        for j, (x, y) in enumerate(zip(a, b)):
            if x == y:
                continue
            nx, ny = _to_number(x), _to_number(y)
            if nx is not None and ny is not None:
                if math.isnan(nx) and math.isnan(ny):
                    continue
                if math.isclose(nx, ny, abs_tol=1e-9, rel_tol=1e-10):
                    worst = max(worst, abs(nx - ny))
                    continue
            raise ValueError(f"row {i} column {j}: {x!r} vs {y!r}")
    return worst
