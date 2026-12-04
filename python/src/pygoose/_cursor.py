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

"""Row-oriented cursor for DB-API consumers."""

from itertools import islice

from ._ffi import GooseError


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.arraysize = 1
        self.description = None
        self.rowcount = -1
        self._rows = None

    def __enter__(self):
        if self.connection is None:
            raise GooseError("Cursor is closed")
        return self

    def __exit__(self, *args):
        self.close()

    def execute(self, operation, parameters=None):
        if self.connection is None:
            raise GooseError("Cursor is closed")
        self._rows = None
        self.description = None
        result = self.connection.sql(operation, parameters)
        self.description = [(f.name, f.format, None, None, None, None, f.nullable)
                            for f in result.schema] or None
        self._rows = iter(result)
        return self

    def executemany(self, operation, seq_of_parameters):
        if self.connection is None:
            raise GooseError("Cursor is closed")
        self._rows = self.description = None
        for parameters in seq_of_parameters:
            self.execute(operation, parameters)
            for _ in self._rows:
                pass
        return self

    def _query(self):
        if self._rows is None:
            raise GooseError("Cursor has no current result")
        return self._rows

    def fetchone(self):
        return next(self._query(), None)

    def fetchmany(self, size=None):
        return list(islice(self._query(), self.arraysize if size is None else size))

    def fetchall(self):
        return list(self._query())

    def __iter__(self):
        return iter(self.fetchone, None)

    def close(self):
        self._rows = None
        self.connection = None
