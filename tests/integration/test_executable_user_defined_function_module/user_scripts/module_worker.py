#!/usr/bin/python3
"""A module of executable UDFs over one UInt64 column, in the ColumnBinary format: `echo` returns
its argument and `add_one` adds one to it. Speaks ClickHouse's module protocol, see
`ShellCommandSourceCoordinator::Configuration::module_symbols`.

Usage: module_worker.py pipe|shm
"""

import mmap
import os
import struct
import sys

HEADER_BYTES = 16
DESCRIPTOR_BYTES = 40
COL_FIXED64 = 4
COL_IS_CONST = 0x80
SHARED_MEMORY_FD = 3

stdin = sys.stdin.buffer
stdout = sys.stdout.buffer


def read_exact(size, eof_ok=False):
    data = b""
    while len(data) < size:
        chunk = stdin.read(size - len(data))
        if not chunk:
            if eof_ok and not data:
                return None
            raise EOFError(f"input ended after {len(data)} of {size} bytes")
        data += chunk
    return data


FUNCTIONS = {
    "echo": lambda values: values,
    "add_one": lambda values: [value + 1 for value in values],
}


def read_symbols():
    if read_exact(8) != b"CHUDFMOD":
        raise ValueError("expected a module handshake")
    version, count = struct.unpack("<II", read_exact(8))
    if version != 1:
        raise ValueError(f"unsupported module protocol version {version}")
    symbols = []
    for _ in range(count):
        (length,) = struct.unpack("<I", read_exact(4))
        symbols.append(read_exact(length).decode())
    stdout.write(bytes(1 if symbol in FUNCTIONS else 0 for symbol in symbols))
    stdout.flush()
    return [FUNCTIONS.get(symbol) for symbol in symbols]


def apply(function, frame):
    """Runs a function on a one-column UInt64 frame and returns the one-column result frame."""
    magic, version, _, rows, columns = struct.unpack_from("<IHHII", frame, 0)
    column_type, null_offset, _, data_offset, _ = struct.unpack_from("<5Q", frame, HEADER_BYTES)
    if columns != 1 or column_type & ~COL_IS_CONST != COL_FIXED64 or null_offset != 0:
        raise ValueError(f"expected one UInt64 column, got {columns} columns of type {column_type}")
    count = 1 if column_type & COL_IS_CONST else rows
    values = struct.unpack_from(f"<{count}Q", frame, data_offset)
    data = struct.pack(f"<{count}Q", *function(values))
    header = struct.pack("<IHHII", magic, version, 0, rows, 1)
    descriptor = struct.pack("<5Q", column_type, 0, 0, HEADER_BYTES + DESCRIPTOR_BYTES, len(data))
    return header + descriptor + data


def serve_pipe(functions):
    while True:
        index = read_exact(4, eof_ok=True)
        if index is None:
            return
        (symbol_index,) = struct.unpack("<I", index)
        header = read_exact(HEADER_BYTES)
        (columns,) = struct.unpack_from("<I", header, 12)
        descriptors = read_exact(columns * DESCRIPTOR_BYTES)
        end = HEADER_BYTES + len(descriptors)
        for column in range(columns):
            _, _, _, data_offset, data_size = struct.unpack_from("<5Q", descriptors, column * DESCRIPTOR_BYTES)
            end = max(end, data_offset + data_size)
        frame = header + descriptors + read_exact(end - HEADER_BYTES - len(descriptors))
        stdout.write(apply(functions[symbol_index], frame))
        stdout.flush()


def serve_shared_memory(functions):
    region = None
    while True:
        request = read_exact(24, eof_ok=True)
        if request is None:
            return
        region_size, frame_size, symbol_index = struct.unpack("<3Q", request)
        if region is None or len(region) != region_size:
            region = mmap.mmap(SHARED_MEMORY_FD, region_size)
        result = apply(functions[symbol_index], bytes(region[:frame_size]))
        offset = (frame_size + 63) & ~63
        if offset + len(result) > len(region):
            os.ftruncate(SHARED_MEMORY_FD, max(2 * len(region), offset + len(result)))
            region = mmap.mmap(SHARED_MEMORY_FD, os.fstat(SHARED_MEMORY_FD).st_size)
        region[offset : offset + len(result)] = result
        stdout.write(struct.pack("<QQ", offset, len(result)))
        stdout.flush()


if __name__ == "__main__":
    functions = read_symbols()
    if sys.argv[1] == "shm":
        serve_shared_memory(functions)
    else:
        serve_pipe(functions)
