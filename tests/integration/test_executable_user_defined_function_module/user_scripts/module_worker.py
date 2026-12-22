#!/usr/bin/python3
"""A module of executable UDFs over UInt64 columns, in the ColumnBinary format: `echo` returns its
argument, `add_one` adds one to it and `add` adds its second argument to its first. Speaks ClickHouse's
module protocol, see `ShellCommandSourceCoordinator::Configuration::module_symbols`. It runs any
chain of these functions, except one that ends in `echo`, so that a refused chain can be tested.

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

CALL_KIND_MASK = 0xC0000000
CALL_CHAIN = 0x80000000
CALL_QUESTION = 0xC0000000
CALL_VALUE_MASK = 0x3FFFFFFF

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


# name: (number of arguments, function of the argument columns)
FUNCTIONS = {
    "echo": (1, lambda values: values),
    "add_one": (1, lambda values: [value + 1 for value in values]),
    "add": (2, lambda values, addends: [value + addend for value, addend in zip(values, addends)]),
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
    return symbols


def read_call(header):
    """Returns the kind of a call and the symbol indexes it names, given its u32 header."""
    kind = header & CALL_KIND_MASK
    if kind == 0:
        return 0, [header]
    count = header & CALL_VALUE_MASK
    return kind, list(struct.unpack(f"<{count}I", read_exact(4 * count)))


def can_run(symbols, call):
    names = [symbols[index] for index in call]
    return all(name in FUNCTIONS for name in names) and names[-1] != "echo"


def read_columns(frame):
    _, _, _, rows, columns = struct.unpack_from("<IHHII", frame, 0)
    result = []
    for column in range(columns):
        column_type, null_offset, _, data_offset, _ = struct.unpack_from("<5Q", frame, HEADER_BYTES + column * DESCRIPTOR_BYTES)
        if column_type & ~COL_IS_CONST != COL_FIXED64 or null_offset != 0:
            raise ValueError(f"expected UInt64 columns, got type {column_type}")
        if column_type & COL_IS_CONST:
            result.append(list(struct.unpack_from("<Q", frame, data_offset)) * rows)
        else:
            result.append(list(struct.unpack_from(f"<{rows}Q", frame, data_offset)))
    return rows, result


def run(symbols, call, frame):
    """Runs a call, innermost function first, on a frame and returns the one-column result frame."""
    rows, columns = read_columns(frame)
    arity, function = FUNCTIONS[symbols[call[0]]]
    values, columns = function(*columns[:arity]), columns[arity:]
    for index in call[1:]:
        arity, function = FUNCTIONS[symbols[index]]
        values, columns = function(values, *columns[: arity - 1]), columns[arity - 1 :]
    data = struct.pack(f"<{rows}Q", *values)
    header = struct.pack("<IHHII", 0x4E494243, 1, 0, rows, 1)
    descriptor = struct.pack("<5Q", COL_FIXED64, 0, 0, HEADER_BYTES + DESCRIPTOR_BYTES, len(data))
    return header + descriptor + data


def serve_pipe(symbols):
    while True:
        prefix = read_exact(4, eof_ok=True)
        if prefix is None:
            return
        kind, call = read_call(struct.unpack("<I", prefix)[0])
        if kind == CALL_QUESTION:
            stdout.write(bytes([1 if can_run(symbols, call) else 0]))
            stdout.flush()
            continue
        header = read_exact(HEADER_BYTES)
        (columns,) = struct.unpack_from("<I", header, 12)
        descriptors = read_exact(columns * DESCRIPTOR_BYTES)
        end = HEADER_BYTES + len(descriptors)
        for column in range(columns):
            _, _, _, data_offset, data_size = struct.unpack_from("<5Q", descriptors, column * DESCRIPTOR_BYTES)
            end = max(end, data_offset + data_size)
        frame = header + descriptors + read_exact(end - HEADER_BYTES - len(descriptors))
        stdout.write(run(symbols, call, frame))
        stdout.flush()


def serve_shared_memory(symbols):
    region = None
    while True:
        request = read_exact(24, eof_ok=True)
        if request is None:
            return
        region_size, frame_size, header = struct.unpack("<3Q", request)
        kind, call = read_call(header)
        if kind == CALL_QUESTION:
            stdout.write(struct.pack("<QQ", 1 if can_run(symbols, call) else 0, 0))
            stdout.flush()
            continue
        if region is None or len(region) != region_size:
            region = mmap.mmap(SHARED_MEMORY_FD, region_size)
        result = run(symbols, call, bytes(region[:frame_size]))
        offset = (frame_size + 63) & ~63
        if offset + len(result) > len(region):
            os.ftruncate(SHARED_MEMORY_FD, max(2 * len(region), offset + len(result)))
            region = mmap.mmap(SHARED_MEMORY_FD, os.fstat(SHARED_MEMORY_FD).st_size)
        region[offset : offset + len(result)] = result
        stdout.write(struct.pack("<QQ", offset, len(result)))
        stdout.flush()


if __name__ == "__main__":
    symbols = read_symbols()
    if sys.argv[1] == "shm":
        serve_shared_memory(symbols)
    else:
        serve_pipe(symbols)
