#pragma once

#include <memory>

#include <base/BorrowedObjectPool.h>

#include <Common/ShellCommand.h>
#include <Common/ShellCommandSettings.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Processors/ISimpleTransform.h>
#include <Processors/ISource.h>
#include <Processors/Formats/IInputFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/Executors/PullingPipelineExecutor.h>


namespace DB
{

class ShellCommandHolder;
using ShellCommandHolderPtr = std::unique_ptr<ShellCommandHolder>;

using ProcessPool = BorrowedObjectPool<ShellCommandHolderPtr>;

class UDFProcessSubtreeSampler;

struct ShellCommandSourceConfiguration
{
    /// Read fixed number of rows from command output
    bool read_fixed_number_of_rows = false;
    /// Valid only if read_fixed_number_of_rows = true
    bool read_number_of_rows_from_process_output = false;
    /// Valid only if read_fixed_number_of_rows = true
    size_t number_of_rows_to_read = 0;
    /// Max block size
    size_t max_block_size = DEFAULT_BLOCK_SIZE;
    /// Optional accumulator for executable_pool UDF resource accounting.
    /// Only set by the executable_pool UDF factory; other consumers leave it null.
    std::shared_ptr<UDFProcessSubtreeSampler> sampler;
};

class ShellCommandSourceCoordinator
{
public:

    struct Configuration
    {

        /// Script output format
        std::string format;

        /// Command termination timeout in seconds
        size_t command_termination_timeout_seconds = 10;

        /// Timeout for reading data from command stdout
        size_t command_read_timeout_milliseconds = 10000;

        /// Timeout for writing data to command stdin
        size_t command_write_timeout_milliseconds = 10000;

        /// Requested capacity for command stdin/stdout pipes. Zero keeps the OS default.
        size_t command_pipe_capacity = 0;

        /// Reaction when external command outputs data to its stderr.
        ExternalCommandStderrReaction stderr_reaction = ExternalCommandStderrReaction::NONE;

        /// Will throw if the command exited with
        /// non-zero status code.
        /// NOTE: If executable pool is used, we cannot check exit code,
        /// which makes this configuration no effect.
        size_t check_exit_code = false;

        /// Pool size valid only if executable_pool = true
        size_t pool_size = 16;

        /// Max command execution time in seconds. Valid only if executable_pool = true
        size_t max_command_execution_time_seconds = 10;

        /// Should pool of processes be created.
        bool is_executable_pool = false;

        /// Send number_of_rows\n before sending chunk to process.
        bool send_chunk_header = false;

        /// Execute script direct or with /bin/bash.
        bool execute_direct = true;

        /// True when this coordinator runs an executable or executable pool UDF.
        bool is_user_defined_function = false;

        /// Exchange blocks through a shared memory region instead of stdin/stdout, see
        /// `executeOverSharedMemory`. Only for an executable pool in the `ColumnBinary` format.
        bool shared_memory_transport = false;

    };

    explicit ShellCommandSourceCoordinator(const Configuration & configuration_);

    [[nodiscard]] const Configuration & getConfiguration() const
    {
        return configuration;
    }

    Pipe createPipe(
        const std::string & command,
        const VectorWithMemoryTracking<std::string> & arguments,
        Pipes && input_pipes,
        Block sample_block,
        ContextPtr context,
        const ShellCommandSourceConfiguration & source_configuration = {});

    Pipe createPipe(
        const std::string & command,
        Pipes && input_pipes,
        Block sample_block,
        ContextPtr context,
        const ShellCommandSourceConfiguration & source_configuration = {})
    {
        return createPipe(command, {}, std::move(input_pipes), std::move(sample_block), std::move(context), source_configuration);
    }

    Pipe
    createPipe(const std::string & command, const VectorWithMemoryTracking<std::string> & arguments, Block sample_block, ContextPtr context)
    {
        return createPipe(command, arguments, {}, std::move(sample_block), std::move(context), {});
    }

    Pipe createPipe(
        const std::string & command,
        Block sample_block,
        ContextPtr context)
    {
        return createPipe(command, {}, {}, std::move(sample_block), std::move(context), {});
    }

    /** Runs one block through a pool process over shared memory and returns the result column.
      *
      * Every pool process gets the region as descriptor 3: a memfd on Linux, an unlinked temporary
      * file elsewhere. For each block:
      * 1. ClickHouse writes the arguments as a `ColumnBinary` frame at offset 0 of the region and
      *    sends 16 bytes on the process's stdin: the region size and the frame size, both u64
      *    little-endian. The region only grows; the process remaps it when the size changes.
      * 2. The process reads the frame in place and writes a one-column result frame anywhere
      *    after it, growing the region with `ftruncate` if it needs more room. It replies with
      *    16 bytes on stdout: the result offset and the result size, both u64 little-endian.
      *
      * Only these 32 bytes cross the pipes, so a block costs no copy through the kernel.
      */
    ColumnPtr executeOverSharedMemory(
        const std::string & command,
        const VectorWithMemoryTracking<std::string> & arguments,
        const Block & arguments_block,
        const DataTypePtr & result_type,
        ContextPtr context,
        const ShellCommandSourceConfiguration & source_configuration);

private:

    Configuration configuration;

    std::shared_ptr<ProcessPool> process_pool = nullptr;
};

}
