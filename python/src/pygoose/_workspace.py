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
_MOUNT_SCHEMES = ("s3://", "s3a://", "s3n://", "gs://", "gcs://", "az://", "azblob://",
                  "abfs://", "abfss://", "http://", "https://", "file://")
_DECLARATIONS = {"use", "set", "mount", "unmount", "unset", "secret"}


def workspace_tokens(text, *, strict=True):
    pos = 0
    while pos < len(text):
        match = _TOKEN.match(text, pos)
        if match is None:
            if not strict:
                return  # Let the native parser report this token at its original line.
            raise ValueError(f"Invalid workspace token at offset {pos}")
        pos = match.end()
        token = match.group()
        if not token.isspace() and not token.startswith(("#", "//")):
            yield match


def _host_path(raw, parent):
    path = Path(raw)
    if not raw or path.is_absolute():
        return raw
    if raw == "~" or raw.startswith(("~/", "~" + os.sep)):
        home = os.environ.get("USERPROFILE" if os.name == "nt" else "HOME")
        if home:
            return str(Path(home).joinpath(*path.parts[1:]))
    return str(parent / path)


def _anchor_paths(text, parent):
    # The embedded ABI takes DSL text. Replace only path literals and leave the
    # rest, including comments and line breaks, for the native workspace parser.
    parts = []
    end = 0
    previous = ()
    secret_properties = False
    for match in workspace_tokens(text, strict=False):
        token = match.group()
        mount = len(previous) == 3 and previous[0] == "mount" and previous[2] in ("goose", "directory")
        if token in ("{", "}"):
            secret_properties = token == "{" and len(previous) == 3 and previous[0] == "secret"
        path_property = secret_properties and previous[-2:] in (("token_file", "="), ("credential_path", "="))
        if token.startswith('"') and (path_property or mount or previous[-2:] == ("file", "(")):
            try:
                raw = json.loads(token)
            except ValueError:
                break  # Preserve the invalid literal for the native parser.
            uri = mount and (raw.lower().startswith(_MOUNT_SCHEMES) or raw.strip().lower().startswith("sample://"))
            if not uri:
                path = _host_path(raw, parent)
                if path != raw:
                    parts.extend((text[end:match.start()], json.dumps(path)))
                    end = match.end()
        previous = (*previous[-2:], token.lower())
    parts.append(text[end:])
    return "".join(parts)


def read_workspace(value, *, local=True):
    if isinstance(value, str):
        if not value.strip() or "\n" in value or "\x00" in value:
            return value
        first = value.lstrip().split(maxsplit=1)[0].lower()
        if first in _DECLARATIONS or first.startswith(("#", "//")):
            return value
    elif not isinstance(value, os.PathLike):
        raise TypeError("workspace must be a path or DSL text")
    path = Path(value)
    text = path.read_text(encoding="utf-8")
    return _anchor_paths(text, path.parent.resolve()) if local else text
