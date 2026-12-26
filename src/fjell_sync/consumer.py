"""Local JSONL fixture consumer. No storage, authentication or remote access."""

import sys
from typing import BinaryIO

from . import SyncError, _check
from .build import MAX_BYTES, _dump, _load, answer


def consume(stream: BinaryIO, output: BinaryIO) -> None:
    """Return a single answer or a content-free error per bounded input line."""
    while line := stream.readline(MAX_BYTES + 1):
        try:
            if len(line) > MAX_BYTES:
                while line and not line.endswith(b"\n"):
                    line = stream.readline(MAX_BYTES + 1)
                raise SyncError("INVALID")
            query = _load(line)
            _check(query.keys() == {"messages", "required", "detail"}, "INVALID")
            result = answer(query["messages"], query["required"], query["detail"])
        except SyncError:
            result = {"error": "invalid"}
        output.write((_dump(result) + "\n").encode())
        output.flush()


if __name__ == "__main__":
    consume(sys.stdin.buffer, sys.stdout.buffer)
