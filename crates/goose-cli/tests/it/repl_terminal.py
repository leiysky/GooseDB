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

"""Exercise the terminal driver with a real controlling PTY on macOS and Linux."""

import errno
import fcntl
import json
import os
import pty
import re
import select
import signal
import struct
import subprocess
import sys
import termios
import time
from pathlib import Path
from urllib.request import urlopen


def wait_for(fd, marker, transcript, start, dsr_state=None):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if marker in transcript[start:]:
            return
        if select.select([fd], [], [], 0.1)[0]:
            try:
                chunk = os.read(fd, 65536)
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            prev_len = len(transcript)
            transcript.extend(chunk)
            search_from = dsr_state[0] if dsr_state is not None else max(0, prev_len - 3)
            dsr_pos = transcript.rfind(b"\x1b[6n", search_from)
            if dsr_pos != -1:
                if dsr_state is not None:
                    dsr_state[0] = dsr_pos + 4
                if b"\x1b[?2026h" not in transcript[dsr_pos + 4 :]:
                    os.write(fd, b"\x1b[1;1R")
    raise AssertionError(f"Missing {marker!r} in {transcript[start:][-600:]!r}")


def repl(binary, endpoint):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        with urlopen(endpoint + "/api/v1/cluster", timeout=5) as response:
            if json.load(response)["autoscaler"]["healthy_workers"] == 2:
                break
        time.sleep(0.05)
    else:
        raise AssertionError("two progress workers must be registered")
    fixture = Path("progress-events.jsonl").resolve()
    with fixture.open("w") as out:
        for i in range(32000):
            print(json.dumps({"v": i, "k": i % 2}) + " " * 384, file=out)
    child, fd = pty.fork()
    if child == 0:
        try:
            fcntl.ioctl(0, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 180, 0, 0))
            os.execv(binary, [binary, "sql", "--no-workspace", "--threads", "2", "--format", "jsonl"])
        finally:
            os._exit(127)
    data = bytearray()
    dsr_state = [0]
    local = b"goose (local:memory/default)> "
    remote = f"goose (remote:{endpoint.split('://')[1]}/default)> ".encode()
    try:
        def wait_prompt(expected, start):
            wait_for(fd, expected, data, start, dsr_state)
            pos = data.index(expected, start)
            wait_for(fd, b"\x1b[?2026l", data, pos, dsr_state)

        wait_prompt(local, 0)
        for item in [b"catalogs: sample", b".help", b".quit"]:
            assert item in data
        assert b"CALL tpch(6)" not in data

        def enter(statement, expected):
            start = len(data)
            os.write(fd, statement + b"\r")
            if expected in (local, remote, b"   ..> "):
                wait_prompt(expected, start)
            else:
                wait_for(fd, expected, data, start, dsr_state)
            return start

        for alias in [b"?", b"help", b"\\?"]:
            example = b"CALL tpch(6)"
            start = enter(alias, example)
            wait_prompt(local, data.index(example, start) + len(example))
        enter(b'mount demo sample "tpch" {', b"   ..> ")
        enter(b" sf=0.01 }", local)
        enter(b"SELECT", b"   ..> ")
        start = enter(b"42 AS answer;", b'{"answer":42}')
        wait_prompt(local, start)
        enter(f".connect {endpoint}".encode(), remote)
        start = enter(
            (f"SELECT SUM((a.v + b.v) % 7) AS unfinished "
             f"FROM read_json('{fixture}') a JOIN read_json('{fixture}') b ON a.k = b.k;").encode(),
            b"cpu",
        )
        # Read until a live worker has accumulated CPU during the unfinished join.
        with urlopen(endpoint + "/api/v1/jobs?state=running", timeout=5) as response:
            job = next(j for j in json.load(response)["jobs"] if "AS unfinished" in j["sql"])
        assert job["routing_mode"] == "DistributedCluster", job
        workers = job["progress"]["active_workers"]
        assert 1 <= workers <= 2, job
        assert job["progress"]["cpu_capacity"] == 2 * workers, job
        end = re.compile(rb"cpu .{8,24} ([0-9]+\.[0-9])/" + str(2 * workers).encode() + rb"\b")
        offset = start
        for _ in range(80):
            wait_for(fd, b"cpu", data, offset, dsr_state)
            readings = end.findall(re.sub(rb"\x1b\[[0-9;]*m", b"", data[start:]))
            if any(float(value) > 0 for value in readings):
                break
            offset = len(data)
        else:
            raise AssertionError(f"Missing active worker CPU in {data[start:][-1000:]!r}")
        assert re.search(rb"(scan +[0-9]+%|finishing)", re.sub(rb"\x1b\[[0-9;]*m", b"", data[start:]))
        offset = len(data)
        os.write(fd, b"\x03")
        wait_prompt(remote, offset)
        assert b"\r\x1b[2K" in data[offset:]
        enter(b".set color off", remote)
        start = enter(
            (f"SELECT SUM((a.v + b.v) % 7) FROM read_json('{fixture}') a "
             f"JOIN read_json('{fixture}') b ON a.k = b.k;").encode(),
            b"cpu",
        )
        frame = data[data.rindex(b"\r\x1b[2K", start):]
        assert b"\x1b[36m" not in frame and "•".encode() not in frame
        offset = len(data)
        os.write(fd, b"\x03")
        wait_prompt(remote, offset)
        enter(b".connect :memory:", local)
        start = enter(b"SELECT 7 AS restored;", b'{"restored":7}')
        wait_prompt(local, data.index(b'{"restored":7}', start))
        start = len(data)
        os.write(fd, b"unfinished")
        wait_for(fd, b"unfinished", data, start, dsr_state)
        start = len(data)
        os.write(fd, b"\x03")
        wait_for(fd, b"\x1b[?2004l", data, start, dsr_state)
        wait_prompt(local, data.index(b"\x1b[?2004l", start))
        start = len(data)
        os.write(fd, b"\x03")
        wait_for(fd, b"\x1b[?2004l", data, start, dsr_state)
        wait_prompt(local, data.index(b"\x1b[?2004l", start))
        os.write(fd, b"\x03")
        deadline = time.monotonic() + 20
        eof = False
        while time.monotonic() < deadline:
            if not eof and select.select([fd], [], [], 0.02)[0]:
                try:
                    chunk = os.read(fd, 65536)
                except OSError as err:
                    if err.errno != errno.EIO:
                        raise
                    chunk = b""
                if chunk:
                    data.extend(chunk)
                else:
                    eof = True
            done, status = os.waitpid(child, os.WNOHANG)
            if done:
                child = None
                assert os.waitstatus_to_exitcode(status) == 0
                break
            if eof:
                time.sleep(0.01)
        assert child is None, f"two empty interrupts must exit the editor: {data[-1000:]!r}"
    finally:
        os.close(fd)
        if child is not None:
            try:
                os.kill(child, signal.SIGTERM)
            except ProcessLookupError:
                pass
            deadline = time.monotonic() + 2
            while not os.waitpid(child, os.WNOHANG)[0]:
                if time.monotonic() >= deadline:
                    os.kill(child, signal.SIGKILL)
                    os.waitpid(child, 0)
                    break
                time.sleep(0.02)


def slow_stdin(binary, terminal, no_color=False):
    # Block the reader on stdin until the observer has had time to draw.
    read_fd, write_fd = pty.openpty() if terminal else os.pipe()
    command = [binary, "sql", "--no-workspace", "--format", "jsonl", "-c",
               "SELECT COUNT(*) AS n FROM read_csv('-')"]
    environment = os.environ.copy()
    if no_color:
        environment["NO_COLOR"] = "1"
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=write_fd, env=environment) as proc:
        data = bytearray()
        try:
            if terminal:
                wait_for(read_fd, b"rows/s", data, 0)
            else:
                time.sleep(2.2)
            output, _ = proc.communicate(b"n\n1\n2\n", timeout=20)
            assert proc.returncode == 0 and output.strip() == b'{"n":2}', output
            while select.select([read_fd], [], [], 0.1)[0]:
                try:
                    chunk = os.read(read_fd, 65536)
                except OSError:
                    break
                if not chunk:
                    break
                data.extend(chunk)
            if terminal:
                assert b"avg " in data and b"MB/s" in data and data.endswith(b"\n"), data
                assert (b"\x1b[2m" in data) == (not no_color)
                assert (b"\x1b[32m" in data) == (not no_color)
            else:
                assert data == b"", data
        finally:
            os.close(write_fd)
            os.close(read_fd)
            if proc.poll() is None:
                proc.kill()


if __name__ == "__main__":
    binary, endpoint = sys.argv[1:]
    os.environ.update(TERM="xterm", GOOSE_HISTORY="off")
    os.environ.pop("NO_COLOR", None)
    repl(binary, endpoint)
    slow_stdin(binary, True)
    slow_stdin(binary, True, no_color=True)
    slow_stdin(binary, False)
