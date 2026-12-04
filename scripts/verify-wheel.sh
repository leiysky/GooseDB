#!/bin/sh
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

set -eu
test "$#" -eq 1
wheel="$(CDPATH= cd -- "$(dirname -- "$1")" && pwd)/$(basename "$1")"
repo=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"
unset GOOSE_LIB_PATH PYTHONPATH
uv venv --quiet venv
python3 -I "$repo/scripts/verify-python-package.py" "$wheel"
uv pip install --quiet --no-deps --no-index --python venv/bin/python "$wheel"
venv/bin/python - <<'PYTHON'
from pathlib import Path
import sys

import pygoose
from pygoose import _ffi

package = Path(pygoose.__file__).resolve().parent
assert package.is_relative_to(Path(sys.prefix).resolve()), package
assert _ffi._library_path().parent == package / "_lib", _ffi._library_path()
print(pygoose.version())

if sys.platform == "linux":
    import os
    import signal

    def check_query():
        with pygoose.connect() as db:
            assert db.sql("SELECT 42").fetchall() == [(42,)]

    check_query()
    # Bound a failure inside the at-fork handlers as well.
    signal.alarm(10)
    pid = os.fork()
    if pid == 0:
        # A blocked native thread must terminate the test even with the GIL held.
        signal.alarm(3)
        try:
            check_query()
        except BaseException:
            os._exit(1)
        os._exit(0)
    _, status = os.waitpid(pid, 0)
    signal.alarm(0)
    assert os.waitstatus_to_exitcode(status) == 0, f"post-fork query failed: {status}"
PYTHON
uv pip install --quiet --python venv/bin/python pyarrow polars
GOOSE_TEST_INSTALLED=1 venv/bin/python -m unittest discover -s "$repo/python/tests"
