#pragma once

namespace DB
{

/// Marks a `WriteBuffer` whose `nextImpl` sends the bytes of its working buffer and touches no
/// other memory. A writer that already holds a large contiguous block can then make that block the
/// working buffer for one `next()` instead of copying it into the buffer's own memory
/// (see `ColumnBinaryOutputFormat::writeFrame`).
class WriteBufferSendsWorkingBuffer
{
protected:
    ~WriteBufferSendsWorkingBuffer() = default;
};

}
