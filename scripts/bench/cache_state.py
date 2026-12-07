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

"""Linux source-file page-cache eviction and mincore() residency verification."""

import ctypes
import mmap
import os
import sys
from pathlib import Path


def resident_bytes(fd: int) -> int:
    """Returns bytes of `fd` currently resident in the Linux page cache via mincore()."""
    if sys.platform != "linux":
        return 0
    libc = ctypes.CDLL(None, use_errno=True)
    libc.mmap.argtypes = [
        ctypes.c_void_p,
        ctypes.c_size_t,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_long,
    ]
    libc.mmap.restype = ctypes.c_void_p
    libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    libc.munmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
    size = os.fstat(fd).st_size
    if size == 0:
        return 0
    address = libc.mmap(None, size, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
    if address == ctypes.c_void_p(-1).value:
        raise OSError(ctypes.get_errno(), "mmap")
    try:
        page = os.sysconf("SC_PAGE_SIZE")
        states = (ctypes.c_ubyte * ((size + page - 1) // page))()
        if libc.mincore(address, size, states) != 0:
            raise OSError(ctypes.get_errno(), "mincore")
        bits = bytes(states).translate(bytes(n & 1 for n in range(256)))
        return bits.count(b"\x01") * page
    finally:
        libc.munmap(address, size)


def evict_sources(paths: list[Path]) -> dict[str, dict[str, int]]:
    """Evicts every file from Linux page cache with posix_fadvise and verifies residency."""
    records: dict[str, dict[str, int]] = {}
    for path in paths:
        with path.open("rb") as f:
            records[path.name] = {
                "bytes": os.fstat(f.fileno()).st_size,
                "before_resident_bytes": resident_bytes(f.fileno()),
            }
            if hasattr(os, "posix_fadvise") and hasattr(os, "POSIX_FADV_DONTNEED"):
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    for path in paths:
        with path.open("rb") as f:
            records[path.name]["after_resident_bytes"] = resident_bytes(f.fileno())
    return records
