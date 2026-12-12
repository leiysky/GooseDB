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

"""Read workspace DSL and preserve Goosefile-relative local paths for the embedded ABI."""
import json
import os
import re
from pathlib import Path

_TOKEN = re.compile(r'\s+|\#[^\n]*|//[^\n]*|"(?:\\.|[^"\\])*"|[{}=();,\[\]]|[A-Za-z0-9_.+\-]+')
_DECLARATIONS = {"use", "set", "mount", "unmount", "unset", "secret"}


def workspace_tokens(text):
    pos = 0
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if match is None:
            raise ValueError(f"Invalid workspace token at offset {pos}")
        pos = match.end()
        token = match.group()
        if not token.isspace() and not token.startswith(("#", "//")):
            yield match


def workspace_source(value):
    """Return the unchanged DSL and, for files, its parent directory."""
    if isinstance(value, str):
        if not value.strip() or "\n" in value or "\x00" in value:
            return value, None
        first = value.lstrip().split(maxsplit=1)[0].lower()
        if first in _DECLARATIONS or first.startswith(("#", "//")):
            return value, None
    elif not isinstance(value, os.PathLike):
        raise TypeError("workspace must be a path or DSL text")
    path = Path(value)
    return path.read_text(encoding="utf-8"), path.parent


def embedded_workspace(value):
    text, parent = workspace_source(value)
    if parent is None:
        return text
    if "\x00" in text:
        raise ValueError("workspace cannot contain NUL")
    return json.dumps({"dsl": text, "base_dir": str(parent.resolve())})
