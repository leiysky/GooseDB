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

"""Stage the native library only in the platform wheel's build directory."""

import os
import shutil
import sys
from pathlib import Path

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py
from setuptools.errors import SetupError


LIBRARY = {
    "darwin": "libgoose_dataframe.dylib",
    "win32": "libgoose_dataframe.dll",
}.get(sys.platform, "libgoose_dataframe.so")
BUNDLE = os.environ.get("GOOSE_NO_BUNDLE_LIB") != "1"


def find_library():
    if "GOOSE_LIB_PATH" in os.environ:
        override = os.environ["GOOSE_LIB_PATH"]
        if not override:
            raise SetupError("GOOSE_LIB_PATH is empty")
        path = Path(override).expanduser()
        if path.is_file():
            return path
        raise SetupError(f"GOOSE_LIB_PATH must name a shared library file: {path}")
    target = Path(__file__).resolve().parents[1] / "target"
    for profile in ("release", "debug"):
        path = target / profile / LIBRARY
        if path.is_file():
            return path
    raise SetupError(f"Build {LIBRARY} with Cargo or set GOOSE_LIB_PATH to its location")


class GooseDistribution(Distribution):
    def has_ext_modules(self):
        # The ctypes library belongs in platlib even though it is not a Python extension.
        return BUNDLE


class BuildPython(build_py):
    def run(self):
        super().run()
        if self.editable_mode:
            return
        destination = Path(self.build_lib) / "pygoose" / "_lib" / LIBRARY
        if BUNDLE:
            destination.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(find_library(), destination)
        elif destination.parent.exists():
            shutil.rmtree(destination.parent)


class BuildWheel(bdist_wheel):
    def get_tag(self):
        if BUNDLE:
            platform = os.environ.get("GOOSE_WHEEL_PLAT_NAME") or super().get_tag()[2]
            return "py3", "none", platform
        return super().get_tag()


setup(distclass=GooseDistribution, cmdclass={"build_py": BuildPython, "bdist_wheel": BuildWheel})
