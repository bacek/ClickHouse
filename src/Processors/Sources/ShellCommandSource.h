#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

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
    /// For a process of a module (`Configuration::module_symbols`): the indexes of the symbols to run,
    /// one for a single function, or a chain of several, innermost first, run as one call.
    std::vector<UInt32> module_call = {};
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

        /// Non-empty for the process pool of a module: one executable that serves several functions,
        /// one per symbol, and is told on each call which one to run. Only for an executable pool
        /// in the `ColumnBinary` format.
        ///
        /// Right after it starts, a process gets the symbol table on stdin: the 8 bytes `CHUDFMOD`,
        /// a u32 protocol version (1), a u32 symbol count, then each symbol as a u32 length and its
        /// bytes; all integers little-endian. It replies on stdout with one byte per symbol: 1 if it
        /// can run that symbol, 0 if not. A process that rejects a symbol is not used.
        ///
        /// Each call then starts with a u32 little-endian header: before every frame on stdin, or as
        /// the third u64 of a shared memory request. Its top two bits say what follows:
        /// - `00`: the other bits are the index of the one symbol to run.
        /// - `10`: run a chain. The other bits are its length, and that many u32 symbol indexes
        ///   follow the header (after the 24 bytes of a shared memory request), innermost first.
        ///   The frame holds the innermost function's arguments, then the constant arguments of the
        ///   functions around it, in order. The result is the outermost function's.
        /// - `11`: ask whether a chain can run, with no frame. The indexes follow as for `10`.
        ///   The process replies with one byte, 1 or 0, or over shared memory with the usual
        ///   16-byte reply holding 1 or 0 and 0. A process that does not run chains replies 0.
        std::vector<std::string> module_symbols = {};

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

    /** Starts one process of a module, exchanges the symbol table with it and stops it. Returns one
      * flag per symbol of `Configuration::module_symbols`: whether the process can run it. Must be
      * called before the coordinator is shared: later processes must accept the same symbols.
      */
    std::vector<UInt8> probeModuleSymbols(const std::string & command, const VectorWithMemoryTracking<std::string> & arguments);

    /** Returns whether a module's process can run a chain of its symbols, innermost first, as one call.
      * The first question about a chain borrows a pool process; the answer is kept for the module's
      * lifetime. A failure to ask is logged and answered with false, without keeping it.
      */
    bool canRunModuleChain(const std::vector<UInt32> & chain);

    /** Runs one block through a pool process over shared memory and returns the result column.
      *
      * Every pool process gets the region as descriptor 3: a memfd on Linux, an unlinked temporary
      * file elsewhere. For each block:
      * 1. ClickHouse writes the arguments as a `ColumnBinary` frame at offset 0 of the region and
      *    sends 16 bytes on the process's stdin: the region size and the frame size, both u64
      *    little-endian. The region only grows; the process remaps it when the size changes.
      *    A module process gets 24 bytes: the call header follows, as a third u64, and the symbol
      *    indexes of a chain after it (see `Configuration::module_symbols`).
      * 2. The process reads the frame in place and writes a one-column result frame anywhere
      *    after it, growing the region with `ftruncate` if it needs more room. It replies with
      *    16 bytes on stdout: the result offset and the result size, both u64 little-endian.
      *
      * Only these few bytes cross the pipes, so a block costs no copy through the kernel.
      */
    ColumnPtr executeOverSharedMemory(
        const std::string & command,
        const VectorWithMemoryTracking<std::string> & arguments,
        const Block & arguments_block,
        const DataTypePtr & result_type,
        ContextPtr context,
        const ShellCommandSourceConfiguration & source_configuration);

private:

    /// Starts a pool process: with a shared memory region when the transport needs one, and after the
    /// module handshake when this is a module. Throws if the process rejects a symbol that the probe
    /// accepted, unless `accepted_symbols` is given: then it receives one flag per symbol instead.
    /// How `probeModuleSymbols` and `canRunModuleChain` start a process of their own.
    [[nodiscard]] ShellCommand::Config makeModuleQuestionConfig() const;

    std::unique_ptr<ShellCommand> startPoolProcess(
        ShellCommand::Config command_config, ShellCommandHolder & holder, std::vector<UInt8> * accepted_symbols = nullptr) const;

    Configuration configuration;

    /// For a module: the answer of `probeModuleSymbols`. Functions of the symbols it rejected are
    /// not loaded, so a later process may reject them too, but no other.
    std::vector<UInt8> probed_symbols;

    /// The command and arguments `probeModuleSymbols` started, for `canRunModuleChain`.
    std::string module_command;
    VectorWithMemoryTracking<std::string> module_arguments;

    std::mutex module_chains_mutex;
    std::map<std::vector<UInt32>, bool> module_chains;

    std::shared_ptr<ProcessPool> process_pool = nullptr;
};

}
