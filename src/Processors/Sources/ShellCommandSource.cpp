/// Reads a child process's stdout and stderr and writes its stdin, multiplexing the three with
/// `poll`. Windows has no `poll` for pipes - the nearest thing is `WaitForMultipleObjects` on
/// handles - and, more to the point, `ShellCommand` cannot start a child there at all, so nothing
/// can reach this. The out-of-line members are defined so that the executable table function
/// and dictionaries, which do get built, still link.
#if defined(OS_WINDOWS)

#include <Processors/Sources/ShellCommandSource.h>

#include <Common/Exception.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ShellCommandSourceCoordinator::ShellCommandSourceCoordinator(const Configuration & configuration_)
    : configuration(configuration_)
{
}

Pipe ShellCommandSourceCoordinator::createPipe(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    Pipes && input_pipes,
    Block sample_block,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    UNUSED(arguments, input_pipes, sample_block, context, source_configuration);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", command);
}

ColumnPtr ShellCommandSourceCoordinator::executeOverSharedMemory(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    const Block & arguments_block,
    const DataTypePtr & result_type,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    UNUSED(arguments, arguments_block, result_type, context, source_configuration);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", command);
}

std::vector<UInt8> ShellCommandSourceCoordinator::probeModuleSymbols(const std::string & command, const VectorWithMemoryTracking<std::string> & arguments)
{
    UNUSED(arguments);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", command);
}

bool ShellCommandSourceCoordinator::canRunModuleChain(const std::vector<UInt32> &)
{
    return false;
}

}

#else

#include <Processors/Sources/ShellCommandSource.h>

#include <poll.h>

#include <algorithm>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/UDFProcessSubtreeSampler.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ErrnoException.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/scope_guard_safe.h>

#include <IO/WriteHelpers.h>
#include <IO/WriteBufferSendsWorkingBuffer.h>
#include <IO/NullWriteBuffer.h>
#include <IO/ReadHelpers.h>
#include <Formats/ColumnBinaryWire.h>
#include <Formats/FormatFactory.h>
#include <Core/Settings.h>

#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/Pipe.h>
#include <Core/Field.h>

#include <boost/circular_buffer.hpp>
#include <fmt/ranges.h>

#include <csignal>
#include <ranges>

#include <sys/mman.h>
#include <sys/stat.h>
#if defined(OS_LINUX)
#include <sys/syscall.h>
#include <linux/memfd.h>
#else
#include <filesystem>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int TIMEOUT_EXCEEDED;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int CANNOT_FCNTL;
    extern const int CANNOT_POLL;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_FSTAT;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace Setting
{
    extern const SettingsUInt64 executable_udf_max_shared_memory_bytes;
}

static bool tryMakeFdNonBlocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (-1 == flags)
        return false;
    if (-1 == fcntl(fd, F_SETFL, flags | O_NONBLOCK))
        return false;

    return true;
}

static void makeFdNonBlocking(int fd)
{
    bool result = tryMakeFdNonBlocking(fd);
    if (!result)
        throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot set non-blocking mode of pipe");
}

static bool tryMakeFdBlocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    if (-1 == flags)
        return false;

    if (-1 == fcntl(fd, F_SETFL, flags & (~O_NONBLOCK)))
        return false;

    return true;
}

static void makeFdBlocking(int fd)
{
    bool result = tryMakeFdBlocking(fd);
    if (!result)
        throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot set blocking mode of pipe");
}

static int pollWithTimeout(pollfd * pfds, size_t num, size_t timeout_milliseconds)
{
    auto logger = getLogger("TimeoutReadBufferFromFileDescriptor");
    auto describe_fd = [](const auto & pollfd) { return fmt::format("(fd={}, flags={})", pollfd.fd, fcntl(pollfd.fd, F_GETFL)); };

    int res = 0;

    /// Account against one anchor in microseconds: the per-iteration millisecond stopwatch this
    /// replaces truncated a sub-millisecond interruption to 0, so a signal arriving faster than once
    /// per millisecond - the query profiler under load - left the budget untouched and the poll never
    /// expired. Same accounting as `ReadBufferFromFileDescriptor::poll` and `Epoll::getManyReady`.
    /// Clamp before scaling: `timeout_milliseconds` comes from the unrestricted `command_read_timeout` /
    /// `command_write_timeout` settings, so a huge value would wrap in the multiplication and could then
    /// round a non-zero remainder down to zero.
    const UInt64 timeout_microseconds
        = std::min<UInt64>(timeout_milliseconds, std::numeric_limits<UInt64>::max() / 1000) * 1000;
    UInt64 remaining_microseconds = timeout_microseconds;
    Stopwatch watch;

    while (true)
    {
        LOG_TEST(logger, "Polling descriptors: {}", fmt::join(std::span(pfds, pfds + num) | std::views::transform(describe_fd), ", "));

        res = poll(
            pfds,
            static_cast<nfds_t>(num),
            static_cast<int>(std::min<UInt64>(
                (remaining_microseconds + 999) / 1000, static_cast<UInt64>(std::numeric_limits<int>::max()))));

        if (res < 0)
        {
            if (errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll");

            /// A zero timeout is a non-blocking readiness probe, so there is no deadline to exhaust:
            /// retry it rather than letting a signal report the descriptor as not ready.
            if (timeout_microseconds == 0)
                continue;

            const UInt64 elapsed_microseconds = watch.elapsedMicroseconds();
            if (elapsed_microseconds >= timeout_microseconds)
            {
                LOG_TEST(logger, "Timeout exceeded: elapsed={}us, timeout={}us", elapsed_microseconds, timeout_microseconds);
                res = 0;
                break;
            }
            remaining_microseconds = timeout_microseconds - elapsed_microseconds;
        }
        else
        {
            break;
        }
    }

    LOG_TEST(
        logger,
        "Poll for descriptors: {} returned {}",
        fmt::join(std::span(pfds, pfds + num) | std::views::transform(describe_fd), ", "),
        res);

    return res;
}

static bool pollFd(int fd, size_t timeout_milliseconds, int events)
{
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = static_cast<int16_t>(events);
    pfd.revents = 0;

    return pollWithTimeout(&pfd, 1, timeout_milliseconds) > 0;
}

class TimeoutReadBufferFromFileDescriptor : public BufferWithOwnMemory<ReadBuffer>
{
public:
    explicit TimeoutReadBufferFromFileDescriptor(
        int stdout_fd_,
        int stderr_fd_,
        size_t timeout_milliseconds_,
        ExternalCommandStderrReaction stderr_reaction_,
        UDFProcessSubtreeSampler * sampler_)
        : stdout_fd(stdout_fd_)
        , stderr_fd(stderr_fd_)
        , timeout_milliseconds(timeout_milliseconds_)
        , stderr_reaction(stderr_reaction_)
        , sampler(sampler_)
    {
        makeFdNonBlocking(stdout_fd);
        makeFdNonBlocking(stderr_fd);

        pfds[0].fd = stdout_fd;
        pfds[0].events = POLLIN;
        pfds[1].fd = stderr_fd;
        pfds[1].events = POLLIN;

        if (stderr_reaction == ExternalCommandStderrReaction::NONE)
            num_pfds = 1;
        else
            num_pfds = 2;
    }

    bool nextImpl() override
    {
        size_t bytes_read = 0;

        while (!bytes_read)
        {
            pfds[0].revents = 0;
            pfds[1].revents = 0;
            int num_events = pollWithTimeout(pfds, num_pfds, timeout_milliseconds);
            if (num_events <= 0)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Pipe read timeout exceeded {} milliseconds", timeout_milliseconds);

            bool has_stdout = pfds[0].revents > 0;
            bool has_stderr = pfds[1].revents > 0;

            if (has_stderr)
            {
                if (stderr_read_buf == nullptr)
                    stderr_read_buf.reset(new char[BUFFER_SIZE]);
                ssize_t res = ::read(stderr_fd, stderr_read_buf.get(), BUFFER_SIZE);
                if (res > 0)
                {
                    std::string_view str(stderr_read_buf.get(), res);
                    if (stderr_reaction == ExternalCommandStderrReaction::THROW)
                    {
                        /// Accumulate stderr up to safety limit
                        size_t current_size = stderr_full_output ? stderr_full_output->size() : 0;
                        if (current_size < MAX_STDERR_SIZE)
                        {
                            if (!stderr_full_output)
                                stderr_full_output.emplace();
                            size_t bytes_to_append = std::min(static_cast<size_t>(res), MAX_STDERR_SIZE - current_size);
                            stderr_full_output->append(str.begin(), str.begin() + bytes_to_append);
                        }
                    }
                    else if (stderr_reaction == ExternalCommandStderrReaction::LOG)
                    {
                        LOG_WARNING(getLogger("TimeoutReadBufferFromFileDescriptor"), "Executable generates stderr: {}", str);
                    }
                    else if (stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST)
                    {
                        res = std::min(ssize_t(stderr_result_buf.reserve()), res);
                        if (res > 0)
                            stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.begin() + res);
                    }
                    else if (stderr_reaction == ExternalCommandStderrReaction::LOG_LAST)
                    {
                        stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.begin() + res);
                    }
                }
            }

            if (has_stdout)
            {
                ssize_t res = ::read(stdout_fd, internal_buffer.begin(), internal_buffer.size());

                if (-1 == res && errno != EINTR)
                    throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from pipe");

                if (res == 0)
                {
                    /// EOF on stdout - drain remaining stderr before returning
                    if (stderr_reaction != ExternalCommandStderrReaction::NONE
                        && stderr_reaction != ExternalCommandStderrReaction::LOG)
                    {
                        static constexpr int STDERR_DRAIN_TIMEOUT_MS = 100;  /// Short timeout for remaining stderr after stdout EOF

                        while (true)
                        {
                            pfds[1].revents = 0;
                            int stderr_events = pollWithTimeout(&pfds[1], 1, STDERR_DRAIN_TIMEOUT_MS);
                            if (stderr_events <= 0)
                                break;

                            if (pfds[1].revents <= 0)
                                break;

                            if (stderr_read_buf == nullptr)
                                stderr_read_buf.reset(new char[BUFFER_SIZE]);
                            ssize_t stderr_res = ::read(stderr_fd, stderr_read_buf.get(), BUFFER_SIZE);
                            if (stderr_res <= 0)
                                break;

                            std::string_view str(stderr_read_buf.get(), stderr_res);
                            if (stderr_reaction == ExternalCommandStderrReaction::THROW)
                            {
                                size_t current_size = stderr_full_output ? stderr_full_output->size() : 0;
                                if (current_size >= MAX_STDERR_SIZE)
                                    break;
                                if (!stderr_full_output)
                                    stderr_full_output.emplace();
                                size_t bytes_to_append = std::min(static_cast<size_t>(stderr_res), MAX_STDERR_SIZE - current_size);
                                stderr_full_output->append(str.begin(), str.begin() + bytes_to_append);
                            }
                            else if (stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST)
                            {
                                ssize_t to_insert = std::min(ssize_t(stderr_result_buf.reserve()), stderr_res);
                                if (to_insert > 0)
                                    stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.begin() + to_insert);
                            }
                            else if (stderr_reaction == ExternalCommandStderrReaction::LOG_LAST)
                            {
                                stderr_result_buf.insert(stderr_result_buf.end(), str.begin(), str.begin() + stderr_res);
                            }
                        }
                    }
                    break;
                }

                if (res > 0)
                {
                    bytes_read += res;
                    if (sampler)
                    {
                        sampler->recordOutputBytes(static_cast<size_t>(res));
                        /// The child produced this output, so it was running; sample its subtree VmHWM.
                        /// It may have already exited (short-lived UDF) — then the read finds no VmHWM
                        /// and this is a harmless no-op. Also a no-op on the pool path (executable_root_pid <= 0).
                        sampler->sampleExecutablePeak();
                    }
                }
            }
        }

        if (bytes_read > 0)
        {
            setWorkingBufferFromInternal();
            working_buffer.resize(bytes_read);
        }
        else
        {
            /// Concluding best-effort tail sample. The function has closed stdout, so
            /// this is the last point it is typically still alive; take one final
            /// subtree sample (bypassing the throttle) to catch a peak reached after
            /// the last IO sample but before EOF. Fired once; a no-op on the pool path
            /// and harmless if the child has already exited. This is a single tail
            /// attempt, not continuous sampling during the post-output reap.
            /// This concluding sample is best-effort and is intentionally NOT covered
            /// by a deterministic test — whether the child is still resident when EOF
            /// is detected is timing-dependent, so any assertion on it would be
            /// flaky; the deterministic guarantees (output-phase capture, max-not-sum,
            /// parent-independence) are covered by the integration tests.
            if (sampler && !final_sample_taken)
            {
                final_sample_taken = true;
                sampler->sampleExecutablePeak(/*is_final=*/true);
            }
            return false;
        }

        return true;
    }

    ~TimeoutReadBufferFromFileDescriptor() override
    {
        /// Do not touch stdout_fd/stderr_fd here: they are owned by the ShellCommand, which may
        /// already have closed them (`ShellCommand::wait` closes the streams), and the numbers may
        /// be recycled by another thread. An fcntl on them would corrupt an unrelated descriptor.

        // Handle LOG_FIRST and LOG_LAST cases with circular buffer
        if (!stderr_result_buf.empty())
        {
            String stderr_result;
            stderr_result.reserve(stderr_result_buf.size());
            stderr_result.append(stderr_result_buf.begin(), stderr_result_buf.end());

            if (stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST || stderr_reaction == ExternalCommandStderrReaction::LOG_LAST)
            {
                LOG_WARNING(
                    getLogger("ShellCommandSource"),
                    "Executable generates stderr at the {}: {}",
                    stderr_reaction == ExternalCommandStderrReaction::LOG_FIRST ? "beginning" : "end",
                    stderr_result);
            }
        }
    }

    /// Check if stderr was accumulated (for THROW mode)
    [[nodiscard]] bool hasStderr() const { return stderr_full_output.has_value(); }

    /// Get accumulated stderr content (for THROW mode)
    [[nodiscard]] const String & getStderr() const { return *stderr_full_output; }

    /// Get buffered stderr content from circular buffer (for LOG_FIRST/LOG_LAST modes)
    /// Clears the buffer to prevent duplicate logging in destructor
    String consumeBufferedStderr()
    {
        if (stderr_result_buf.empty())
            return {};
        String result;
        result.reserve(stderr_result_buf.size());
        result.append(stderr_result_buf.begin(), stderr_result_buf.end());
        stderr_result_buf.clear();
        return result;
    }

private:
    int stdout_fd;
    int stderr_fd;
    size_t timeout_milliseconds;
    ExternalCommandStderrReaction stderr_reaction;
    UDFProcessSubtreeSampler * sampler;
    bool final_sample_taken = false;

    static constexpr size_t BUFFER_SIZE = 4_KiB;
    static constexpr size_t MAX_STDERR_SIZE = 1_MiB;  /// Safety limit for stderr accumulation
    pollfd pfds[2]{};
    size_t num_pfds;
    std::unique_ptr<char[]> stderr_read_buf;
    boost::circular_buffer_space_optimized<char> stderr_result_buf{BUFFER_SIZE};
    std::optional<String> stderr_full_output;  /// For THROW mode: accumulate stderr up to MAX_STDERR_SIZE
};

class TimeoutWriteBufferFromFileDescriptor : public BufferWithOwnMemory<WriteBuffer>, public WriteBufferSendsWorkingBuffer
{
public:
    explicit TimeoutWriteBufferFromFileDescriptor(int fd_, size_t timeout_milliseconds_, UDFProcessSubtreeSampler * sampler_)
        : fd(fd_), timeout_milliseconds(timeout_milliseconds_), sampler(sampler_)
    {
        makeFdNonBlocking(fd);
    }

    void nextImpl() override
    {
        if (!offset())
            return;

        size_t bytes_written = 0;

        while (bytes_written != offset())
        {
            if (!pollFd(fd, timeout_milliseconds, POLLOUT))
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Pipe write timeout exceeded {} milliseconds", timeout_milliseconds);

            ssize_t res = ::write(fd, working_buffer.begin() + bytes_written, offset() - bytes_written);

            if ((-1 == res || 0 == res) && errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR, "Cannot write into pipe");

            if (res > 0)
            {
                bytes_written += res;
                if (sampler)
                {
                    sampler->recordInputBytes(static_cast<size_t>(res));
                    /// The child's stdin is still open (this write succeeded), so it was
                    /// running; sample its subtree VmHWM. It may exit before we sample — a
                    /// harmless no-op. Also a no-op on the pool path (executable_root_pid <= 0).
                    sampler->sampleExecutablePeak();
                }
            }
        }
    }

    /// Restore blocking mode before the command is returned to the process pool.
    /// Safe only while the fd is provably open (the send-data task calls this right
    /// before closing/returning); the destructor must not do it, see
    /// ~TimeoutReadBufferFromFileDescriptor.
    void reset() const
    {
        makeFdBlocking(fd);
    }

private:
    int fd;
    size_t timeout_milliseconds;
    UDFProcessSubtreeSampler * sampler;
};

/// The memory a pool process shares with ClickHouse for `executeOverSharedMemory`, mapped into
/// both. Either side may grow it; the other remaps on the next exchange.
///
/// On Linux it is a memfd. Elsewhere it is a file in the temporary directory, unlinked as soon as
/// it is created so nothing is left behind: POSIX shared memory objects cannot back it, because
/// macOS lets `ftruncate` size such an object only once and the region has to grow.
class SharedMemoryRegion
{
public:
    SharedMemoryRegion()
    {
#if defined(OS_LINUX)
        int created = static_cast<int>(syscall(SYS_memfd_create, "clickhouse-udf", MFD_CLOEXEC));
        if (created == -1)
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot create a shared memory region for an executable UDF");
#else
        std::string path = (std::filesystem::temp_directory_path() / "clickhouse-udf-XXXXXX").string();
        int created = ::mkostemp(path.data(), O_CLOEXEC);
        if (created == -1)
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot create a shared memory file {} for an executable UDF", path);
        if (-1 == ::unlink(path.c_str()))
        {
            [[maybe_unused]] int err = ::close(created);
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot unlink the shared memory file {}", path);
        }
#endif
        /// Keep it clear of the low descriptors `ShellCommand` sets up in the child, so no `dup2` there replaces it.
        fd = fcntl(created, F_DUPFD_CLOEXEC, 16);
        [[maybe_unused]] int err = ::close(created);
        if (fd == -1)
            throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot duplicate a shared memory descriptor");
    }

    ~SharedMemoryRegion()
    {
        if (data)
            ::munmap(data, mapped_size);
        ::close(fd);
    }

    SharedMemoryRegion(const SharedMemoryRegion &) = delete;
    SharedMemoryRegion & operator=(const SharedMemoryRegion &) = delete;

    [[nodiscard]] int getFD() const { return fd; }
    [[nodiscard]] size_t size() const { return mapped_size; }
    [[nodiscard]] uint8_t * begin() const { return data; }

    /// Grows the region to hold at least `size` bytes.
    void reserve(size_t size)
    {
        if (size <= mapped_size)
            return;
        size_t new_size = std::max<size_t>(mapped_size * 2, 1_MiB);
        while (new_size < size)
            new_size *= 2;
        if (-1 == ::ftruncate(fd, static_cast<off_t>(new_size)))
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot grow a shared memory region to {} bytes", new_size);
        map(new_size);
    }

    /// Maps the bytes the process added by growing the region.
    void refresh()
    {
        struct stat st{};
        if (-1 == ::fstat(fd, &st))
            throw ErrnoException(ErrorCodes::CANNOT_FSTAT, "Cannot stat a shared memory region");
        if (static_cast<size_t>(st.st_size) > mapped_size)
            map(static_cast<size_t>(st.st_size));
    }

private:
    void map(size_t new_size)
    {
#if defined(OS_LINUX)
        void * mapped = data
            ? ::mremap(data, mapped_size, new_size, MREMAP_MAYMOVE)
            : ::mmap(nullptr, new_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
#else
        /// No `mremap`: map the new size first, so a failure leaves the old mapping in place.
        void * mapped = ::mmap(nullptr, new_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (mapped != MAP_FAILED && data)
            ::munmap(data, mapped_size);
#endif
        if (mapped == MAP_FAILED)
            throw ErrnoException(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot map {} bytes of a shared memory region", new_size);
        data = static_cast<uint8_t *>(mapped);
        mapped_size = new_size;
    }

    int fd = -1;
    uint8_t * data = nullptr;
    size_t mapped_size = 0;
};

class ShellCommandHolder
{
public:
    using ShellCommandBuilderFunc = std::function<std::unique_ptr<ShellCommand>(ShellCommandHolder &)>;

    explicit ShellCommandHolder(ShellCommandBuilderFunc && func_)
        : func(std::move(func_))
    {}

    std::unique_ptr<ShellCommand> buildCommand()
    {
        if (returned_command)
            return std::move(returned_command);

        return func(*this);
    }

    void returnCommand(std::unique_ptr<ShellCommand> command)
    {
        returned_command = std::move(command);
    }

    /// Set by the builder of a process that uses `executeOverSharedMemory`; lives as long as that process.
    std::unique_ptr<SharedMemoryRegion> shared_memory;

private:
    std::unique_ptr<ShellCommand> returned_command;
    ShellCommandBuilderFunc func;
};

namespace
{
    /** A stream, that get child process and sends data using tasks in background threads.
    * For each send data task background thread is created. Send data task must send data to process input pipes.
    * ShellCommandPoolSource receives data from process stdout.
    *
    * If process_pool is passed in constructor then after source is destroyed process is returned to pool.
    */
    class ShellCommandSource final : public ISource
    {
    public:

        using SendDataTask = std::function<void()>;

        ShellCommandSource(
            ContextPtr context_,
            const std::string & format_,
            size_t command_read_timeout_milliseconds,
            ExternalCommandStderrReaction stderr_reaction,
            bool check_exit_code_,
            SharedHeader sample_block_,
            std::unique_ptr<ShellCommand> && command_,
            VectorWithMemoryTracking<SendDataTask> && send_data_tasks = {},
            const ShellCommandSourceConfiguration & configuration_ = {},
            std::unique_ptr<ShellCommandHolder> && command_holder_ = nullptr,
            std::shared_ptr<ProcessPool> process_pool_ = nullptr)
            : ISource(std::make_shared<const Block>(sample_block_->cloneEmpty()))
            , context(context_)
            , format(format_)
            , sample_block(sample_block_)
            , command(std::move(command_))
            , configuration(configuration_)
            , timeout_command_out(command->out.getFD(), command->err.getFD(), command_read_timeout_milliseconds, stderr_reaction, configuration_.sampler.get())
            , process_pool(process_pool_)
            , check_exit_code(check_exit_code_)
        {
            try
            {
                /// Not in the initializer list: if a member throws, the caller still owns the holder and returns it.
                command_holder = std::move(command_holder_);

                auto context_for_reading = Context::createCopy(context);
                /// Currently parallel parsing input format cannot read exactly max_block_size rows from input,
                /// so it will be blocked on ReadBufferFromFileDescriptor because this file descriptor represent pipe that does not have eof.
                if (configuration.read_fixed_number_of_rows)
                    context_for_reading->setSetting("input_format_parallel_parsing", false);
                /// Here header auto detection can only cause troubles, since if it
                /// will find "header" the number of input and output rows will not
                /// match.
                context_for_reading->setSetting("input_format_csv_detect_header", false);
                context_for_reading->setSetting("input_format_tsv_detect_header", false);
                context_for_reading->setSetting("input_format_custom_detect_header", false);
                context = context_for_reading;

                for (auto && send_data_task : send_data_tasks)
                {
                    send_data_threads.emplace_back(attachedJob(ThreadName::SEND_TO_SHELL_CMD, [task = std::move(send_data_task), this]() mutable
                    {
                        try
                        {
                            task();
                        }
                        catch (...)
                        {
                            std::lock_guard lock(send_data_lock);
                            exception_during_send_data = std::current_exception();
                        }

                        // In case of exception, the task should be reset in thread
                        // worker function or else it breaks d'tor invariants such
                        // as in ~WriteBuffer.
                        //
                        // For completed execution, the task reset allows to account
                        // memory deallocation in sending data thread group.
                        task = {};
                    }));
                }
                size_t max_block_size = configuration.max_block_size;

                if (configuration.read_fixed_number_of_rows)
                {
                    if (configuration.read_number_of_rows_from_process_output)
                    {
                        /// Initialize executor in generate
                        return;
                    }

                    max_block_size = configuration.number_of_rows_to_read;
                }

                pipeline = QueryPipeline(Pipe(context->getInputFormat(format, timeout_command_out, *sample_block, max_block_size)));
                pipeline.disableProfileEventUpdate();
                executor = std::make_unique<PullingPipelineExecutor>(pipeline);
            }
            catch (...)
            {
                cleanup();
                throw;
            }
        }

        ~ShellCommandSource() override
        {
            cleanup();
        }

    protected:
        void cleanup()
        {
            for (auto & thread : send_data_threads)
                if (thread.joinable())
                    thread.join();

            /// Record this borrow's resource usage before the child is gone. The two
            /// executable UDF types measure it differently.
            if (configuration.sampler)
            {
                if (process_pool)
                {
                    /// Resource accounting must observe the borrow's resident set before
                    /// the worker is torn down or the slot is handed back to the pool —
                    /// either path destroys `/proc/<pid>/{stat,status}` and the sampler
                    /// would then read zero CPU and zero `VmHWM`.
                    /// `recordReleased` reads procfs and may throw, but `cleanup` is
                    /// called from the destructor — swallow any exception so the
                    /// destructor stays noexcept.
                    try
                    {
                        configuration.sampler->recordReleased();
                    }
                    catch (...)
                    {
                        tryLogCurrentException("ShellCommandSource");
                    }
                }
                else if (command)
                {
                    /// Peak memory was sampled from /proc VmHWM during IO, while the child
                    /// was provably alive; by cleanup the child has closed stdout and is
                    /// exiting, so its `/proc` mm fields are gone — no useful sample here.
                    ///
                    /// Capture wait4 rusage for CPU. When `prepare` already waited the child
                    /// via its blocking `wait` (`check_exit_code=true`), `isWaitCalled()` is
                    /// true and this is skipped. A child lingering past the poll budget is left
                    /// to `~ShellCommand`'s bounded `command_termination_timeout` + SIGTERM, so
                    /// profiling cannot turn cleanup into a query hang. No status check: a
                    /// non-zero exit must not raise CHILD_WAS_NOT_EXITED_NORMALLY here.
                    if (!command->isWaitCalled())
                    {
                        try
                        {
                            command->tryWaitWithoutStatusCheck();
                        }
                        catch (...)
                        {
                            tryLogCurrentException("ShellCommandSource");
                        }
                    }

                    /// Peak memory is independent of the wait: it comes from /proc VmHWM
                    /// sampled during IO and stamped by recordExecutableElapsed. CPU requires
                    /// the wait4 rusage and is recorded only when the wait succeeded.
                    configuration.sampler->recordExecutableElapsed();

                    if (command->wasChildResourceUsageCaptured())
                        configuration.sampler->recordExecutableFinished(
                            command->getChildUserTimeMicroseconds(),
                            command->getChildSystemTimeMicroseconds());
                }
            }

            if (command_is_invalid)
                command = nullptr;

            if (command_holder && process_pool)
            {
                /// The default row count is not final until the output header has been read.
                /// `prepare` intentionally keeps the old check: it must not wait on a live pooled worker.
                bool valid_command = configuration.read_fixed_number_of_rows
                    && (!configuration.read_number_of_rows_from_process_output || executor)
                    && current_read_rows >= configuration.number_of_rows_to_read;

                LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

                /// A worker that will not be reused is reaped before its slot is published.
                if (command && valid_command)
                    command_holder->returnCommand(std::move(command));
                else
                    command = nullptr;
                try
                {
                    process_pool->returnObject(std::move(command_holder));
                }
                catch (...)
                {
                    tryLogCurrentException("ShellCommandSource");
                }
            }
        }

        Chunk generate() override
        {
            rethrowExceptionDuringSendDataIfNeeded();

            Chunk chunk;

            try
            {
                if (configuration.read_fixed_number_of_rows)
                {
                    if (!executor && configuration.read_number_of_rows_from_process_output)
                    {
                        readText(configuration.number_of_rows_to_read, timeout_command_out);
                        char dummy = 0;
                        readChar(dummy, timeout_command_out);

                        size_t max_block_size = configuration.number_of_rows_to_read;
                        pipeline = QueryPipeline(Pipe(context->getInputFormat(format, timeout_command_out, *sample_block, max_block_size)));
                        pipeline.disableProfileEventUpdate();
                        executor = std::make_unique<PullingPipelineExecutor>(pipeline);
                    }

                    if (current_read_rows >= configuration.number_of_rows_to_read)
                        return {};
                }

                if (!executor->pull(chunk))
                    return {};

                current_read_rows += chunk.getNumRows();
            }
            catch (...)
            {
                command_is_invalid = true;
                throw;
            }

            return chunk;
        }

        Status prepare() override
        {
            auto status = ISource::prepare();

            if (status == Status::Finished)
            {
                for (auto & thread : send_data_threads)
                    if (thread.joinable())
                        thread.join();

                /// Check if stderr was accumulated before checking exit code
                /// This ensures stderr exceptions take priority over exit code exceptions
                if (timeout_command_out.hasStderr())
                {
                    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                                  "Executable generates stderr: {}", timeout_command_out.getStderr());
                }

                /// Do not wait for a command whose output was not read to the end: it may never exit while its pipes stay open.
                if (check_exit_code && finished)
                {
                    try
                    {
                        if (process_pool)
                        {
                            bool valid_command
                                = configuration.read_fixed_number_of_rows && current_read_rows >= configuration.number_of_rows_to_read;

                            // We can only wait for pooled commands when they are invalid.
                            if (!valid_command)
                                command->wait();
                        }
                        else
                            command->wait();
                    }
                    catch (Exception & e)
                    {
                        /// Enrich exit code exception with buffered stderr content (LOG_FIRST/LOG_LAST modes)
                        String stderr_content = timeout_command_out.consumeBufferedStderr();
                        if (!stderr_content.empty())
                            e.addMessage("Stderr: {}", stderr_content);
                        throw;
                    }
                }

                rethrowExceptionDuringSendDataIfNeeded();
            }

            return status;
        }

        String getName() const override { return "ShellCommandSource"; }

    private:

        void rethrowExceptionDuringSendDataIfNeeded()
        {
            std::lock_guard lock(send_data_lock);
            if (exception_during_send_data)
            {
                command_is_invalid = true;
                std::rethrow_exception(exception_during_send_data);
            }
        }

        ContextPtr context;
        std::string format;
        SharedHeader sample_block;

        std::unique_ptr<ShellCommand> command;
        ShellCommandSourceConfiguration configuration;

        TimeoutReadBufferFromFileDescriptor timeout_command_out;

        size_t current_read_rows = 0;

        ShellCommandHolderPtr command_holder;
        std::shared_ptr<ProcessPool> process_pool;

        bool check_exit_code = false;

        QueryPipeline pipeline;
        std::unique_ptr<PullingPipelineExecutor> executor;

        VectorWithMemoryTracking<ThreadFromGlobalPool> send_data_threads;

        std::mutex send_data_lock;
        std::exception_ptr exception_during_send_data;

        std::atomic<bool> command_is_invalid {false};
    };

    class SendingChunkHeaderTransform final : public ISimpleTransform
    {
    public:
        SendingChunkHeaderTransform(SharedHeader header, WriteBuffer & buffer_)
            : ISimpleTransform(header, header, false)
            , buffer(buffer_)
        {
        }

        String getName() const override { return "SendingChunkHeaderTransform"; }

    protected:

        void transform(Chunk & chunk) override
        {
            writeText(chunk.getNumRows(), buffer);
            writeChar('\n', buffer);
        }

    private:
        WriteBuffer & buffer;
    };

}

namespace
{

/// Sends or receives exactly `size` bytes of a shared memory control message.
void exchangeControlMessage(int fd, uint8_t * message, size_t size, size_t timeout_milliseconds, bool is_write)
{
    size_t done = 0;
    while (done < size)
    {
        if (!pollFd(fd, timeout_milliseconds, is_write ? POLLOUT : POLLIN))
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Pipe {} timeout exceeded {} milliseconds", is_write ? "write" : "read", timeout_milliseconds);

        ssize_t res = is_write ? ::write(fd, message + done, size - done) : ::read(fd, message + done, size - done);
        if (res > 0)
            done += static_cast<size_t>(res);
        else if (res == 0)
            throw Exception(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Executable closed its stdout in the middle of a shared memory exchange");
        else if (errno != EINTR && errno != EAGAIN)
            throw ErrnoException(
                is_write ? ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR : ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR,
                "Cannot {} a shared memory control message", is_write ? "write" : "read");
    }
}

/// The descriptor a pool process of the shared memory transport finds its region at.
constexpr int SHARED_MEMORY_FD = 3;

constexpr char MODULE_HANDSHAKE_MAGIC[8] = {'C', 'H', 'U', 'D', 'F', 'M', 'O', 'D'};
constexpr UInt32 MODULE_PROTOCOL_VERSION = 1;

template <typename T>
void appendLittleEndian(std::string & message, T value)
{
    for (size_t i = 0; i < sizeof(value); ++i)
        message.push_back(static_cast<char>((value >> (8 * i)) & 0xFF));
}

/// What a module call header asks for, in its top two bits: see `Configuration::module_symbols`.
constexpr UInt32 MODULE_CALL_CHAIN = 0x80000000;
constexpr UInt32 MODULE_CALL_QUESTION = 0xC0000000;
constexpr UInt32 MODULE_CALL_VALUE_MASK = 0x3FFFFFFF;

/// The header of a call of a module: the index of one symbol, or `kind` and the length of a chain.
UInt32 encodeModuleCallHeader(const std::vector<UInt32> & call, UInt32 kind)
{
    if (call.empty() || call.size() > MODULE_CALL_VALUE_MASK)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A call of a module names {} symbols", call.size());
    for (UInt32 index : call)
        if (index > MODULE_CALL_VALUE_MASK)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Module symbol index {} does not fit a call header", index);
    if (call.size() == 1 && kind != MODULE_CALL_QUESTION)
        return call.front();
    return kind | static_cast<UInt32>(call.size());
}

/// The symbol indexes that follow the header of a chain; nothing for a call of one symbol.
void appendModuleChainIndexes(std::string & message, const std::vector<UInt32> & call)
{
    if (call.size() < 2)
        return;
    for (UInt32 index : call)
        appendLittleEndian(message, index);
}

/// Sends the symbol table to a freshly started module process and returns its answer: one flag per
/// symbol, 1 if the process can run it.
std::vector<UInt8> exchangeModuleSymbols(
    ShellCommand & process, const std::vector<std::string> & symbols, size_t write_timeout_milliseconds, size_t read_timeout_milliseconds)
{
    std::string message(MODULE_HANDSHAKE_MAGIC, sizeof(MODULE_HANDSHAKE_MAGIC));
    appendLittleEndian(message, MODULE_PROTOCOL_VERSION);
    appendLittleEndian(message, static_cast<UInt32>(symbols.size()));
    for (const auto & symbol : symbols)
    {
        appendLittleEndian(message, static_cast<UInt32>(symbol.size()));
        message += symbol;
    }
    exchangeControlMessage(process.in.getFD(), reinterpret_cast<uint8_t *>(message.data()), message.size(), write_timeout_milliseconds, true);

    std::vector<UInt8> accepted(symbols.size());
    exchangeControlMessage(process.out.getFD(), reinterpret_cast<uint8_t *>(accepted.data()), accepted.size(), read_timeout_milliseconds, false);
    return accepted;
}

/// Lists the symbols a process rejected although the probe of its module accepted them.
std::string listNewlyRejectedSymbols(const std::vector<std::string> & symbols, const std::vector<UInt8> & accepted, const std::vector<UInt8> & probed)
{
    std::string rejected;
    for (size_t i = 0; i < symbols.size(); ++i)
    {
        if (accepted[i] == 1 || (i < probed.size() && probed[i] != 1))
            continue;
        if (!rejected.empty())
            rejected += ", ";
        rejected += symbols[i];
    }
    return rejected;
}

/// Writes the header of a module call (and the indexes of a chain) before every chunk the output
/// format writes to a pool process.
class SendingModuleCallTransform final : public ISimpleTransform
{
public:
    SendingModuleCallTransform(SharedHeader header, WriteBuffer & buffer_, const std::vector<UInt32> & call)
        : ISimpleTransform(header, header, false)
        , buffer(buffer_)
    {
        appendLittleEndian(call_prefix, encodeModuleCallHeader(call, MODULE_CALL_CHAIN));
        appendModuleChainIndexes(call_prefix, call);
    }

    String getName() const override { return "SendingModuleCallTransform"; }

protected:
    void transform(Chunk &) override
    {
        buffer.write(call_prefix.data(), call_prefix.size());
    }

private:
    WriteBuffer & buffer;
    std::string call_prefix;
};

}

ShellCommandSourceCoordinator::ShellCommandSourceCoordinator(const Configuration & configuration_)
    : configuration(configuration_)
{
    if (configuration.is_executable_pool)
        process_pool = std::make_shared<ProcessPool>(configuration.pool_size ? configuration.pool_size : std::numeric_limits<size_t>::max());
}

std::unique_ptr<ShellCommand> ShellCommandSourceCoordinator::startPoolProcess(
    ShellCommand::Config command_config, ShellCommandHolder & holder, std::vector<UInt8> * accepted_symbols) const
{
    if (configuration.shared_memory_transport)
    {
        holder.shared_memory = std::make_unique<SharedMemoryRegion>();
        command_config.inherited_fds = {{SHARED_MEMORY_FD, holder.shared_memory->getFD()}};
    }

    auto process = configuration.execute_direct ? ShellCommand::executeDirect(command_config) : ShellCommand::execute(command_config);
    if (configuration.module_symbols.empty())
        return process;

    std::vector<UInt8> accepted = exchangeModuleSymbols(
        *process, configuration.module_symbols, configuration.command_write_timeout_milliseconds, configuration.command_read_timeout_milliseconds);
    if (accepted_symbols)
    {
        *accepted_symbols = std::move(accepted);
        return process;
    }

    std::string rejected = listNewlyRejectedSymbols(configuration.module_symbols, accepted, probed_symbols);
    if (!rejected.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Executable {} cannot run the module symbols {}", command_config.command, rejected);
    return process;
}

std::vector<UInt8> ShellCommandSourceCoordinator::probeModuleSymbols(const std::string & command, const VectorWithMemoryTracking<std::string> & arguments)
{
    if (configuration.module_symbols.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Probing the symbols of {}, which is not a module", command);

    module_command = command;
    module_arguments = arguments;

    ShellCommandHolder holder([](ShellCommandHolder &) -> std::unique_ptr<ShellCommand> { return nullptr; });
    std::vector<UInt8> accepted;
    auto process = startPoolProcess(makeModuleQuestionConfig(), holder, &accepted);
    /// End of input tells the process to exit; the destructor terminates it if it does not.
    process->in.close();
    probed_symbols = accepted;
    return accepted;
}

ShellCommand::Config ShellCommandSourceCoordinator::makeModuleQuestionConfig() const
{
    ShellCommand::Config command_config(module_command);
    command_config.arguments = module_arguments;
    command_config.pipe_capacity = configuration.command_pipe_capacity;
    command_config.terminate_in_destructor_strategy
        = ShellCommand::DestructorStrategy{true /*terminate_in_destructor*/, SIGTERM, configuration.command_termination_timeout_seconds};
    command_config.register_in_udf_process_registry = configuration.is_user_defined_function;
    return command_config;
}

bool ShellCommandSourceCoordinator::canRunModuleChain(const std::vector<UInt32> & chain)
{
    if (module_command.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Asking about a chain of a module that was not probed");
    if (chain.size() < 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A chain of a module needs at least two symbols, got {}", chain.size());

    {
        std::lock_guard lock(module_chains_mutex);
        if (auto it = module_chains.find(chain); it != module_chains.end())
            return it->second;
    }

    bool can_run = false;
    try
    {
        ShellCommandHolder holder([](ShellCommandHolder &) -> std::unique_ptr<ShellCommand> { return nullptr; });
        auto process = startPoolProcess(makeModuleQuestionConfig(), holder);

        std::string question;
        if (configuration.shared_memory_transport)
        {
            appendLittleEndian(question, static_cast<UInt64>(holder.shared_memory->size()));
            appendLittleEndian(question, UInt64{0});
            appendLittleEndian(question, UInt64{encodeModuleCallHeader(chain, MODULE_CALL_QUESTION)});
        }
        else
        {
            appendLittleEndian(question, encodeModuleCallHeader(chain, MODULE_CALL_QUESTION));
        }
        appendModuleChainIndexes(question, chain);
        exchangeControlMessage(
            process->in.getFD(), reinterpret_cast<uint8_t *>(question.data()), question.size(), configuration.command_write_timeout_milliseconds, true);

        /// One byte over the pipe; over shared memory the usual reply, whose first u64 is the answer.
        UInt8 reply[2 * sizeof(UInt64)] = {};
        const size_t reply_size = configuration.shared_memory_transport ? sizeof(reply) : 1;
        exchangeControlMessage(
            process->out.getFD(), reinterpret_cast<uint8_t *>(reply), reply_size, configuration.command_read_timeout_milliseconds, false);
        const size_t answer_size = std::min(reply_size, sizeof(UInt64));
        can_run = reply[0] == 1 && std::all_of(reply + 1, reply + answer_size, [](UInt8 byte) { return byte == 0; });
        process->in.close();
    }
    catch (...)
    {
        tryLogCurrentException(
            getLogger("ShellCommandSourceCoordinator"),
            fmt::format("Cannot ask {} whether it runs a chain of {} symbols, so the functions are not fused", module_command, chain.size()));
        return false;
    }

    std::lock_guard lock(module_chains_mutex);
    module_chains.emplace(chain, can_run);
    return can_run;
}

Pipe ShellCommandSourceCoordinator::createPipe(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    Pipes && input_pipes,
    Block sample_block,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    ShellCommand::Config command_config(command);
    command_config.arguments = arguments;
    command_config.pipe_capacity = configuration.command_pipe_capacity;
    for (size_t i = 1; i < input_pipes.size(); ++i)
        command_config.write_fds.emplace_back(i + 2);

    std::unique_ptr<ShellCommand> process;
    std::unique_ptr<ShellCommandHolder> process_holder;

    SCOPE_EXIT_SAFE({
        if (process_holder && process_pool)
        {
            process.reset();
            process_pool->returnObject(std::move(process_holder));
        }
    });

    auto destructor_strategy = ShellCommand::DestructorStrategy{true /*terminate_in_destructor*/, SIGTERM, configuration.command_termination_timeout_seconds};
    command_config.terminate_in_destructor_strategy = destructor_strategy;

    command_config.register_in_udf_process_registry = configuration.is_user_defined_function;

    bool is_executable_pool = (process_pool != nullptr);
    if (is_executable_pool)
    {
        /// The builder runs only inside this coordinator's methods, which outlive it.
        bool result = process_pool->tryBorrowObject(
            process_holder,
            [this, command_config]()
            {
                ShellCommandHolder::ShellCommandBuilderFunc func = [this, command_config](ShellCommandHolder & holder)
                {
                    return startPoolProcess(command_config, holder);
                };

                return std::make_unique<ShellCommandHolder>(std::move(func));
            },
            configuration.max_command_execution_time_seconds * 1000);

        /// Pool wait is frozen here on both the success and the timeout-failure
        /// paths so that `PoolWaitMicroseconds` always records contention for a
        /// slot. Any time spent below in `buildCommand` (cold spawn) lands in
        /// `ElapsedMicroseconds` instead.
        if (source_configuration.sampler)
            source_configuration.sampler->recordPoolWaitDone();

        if (!result)
            throw Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                "Could not get process from pool, max command execution timeout exceeded {} seconds",
                configuration.max_command_execution_time_seconds);

        process = process_holder->buildCommand();

        /// Borrow acquired: capture pid for procfs sampling. The pre-snapshot
        /// runs here so `clear_refs` and the utime/stime baseline cover only
        /// the work attributable to this borrow.
        ///
        /// `recordPidAcquired` allocates (vector return from `walkSubtree`,
        /// `unordered_set` and `unordered_map` inserts) and is not noexcept.
        /// If it throws here, `process_holder` is still a local — ownership
        /// does not transfer to `ShellCommandSource` until further below — so
        /// stack unwinding would destroy it without calling `returnObject`,
        /// permanently shrinking the pool's effective capacity by one. Swallow
        /// the exception so the local stays intact for the normal hand-off;
        /// sampling is best-effort and dropping one pre baseline is harmless.
        if (source_configuration.sampler)
        {
            try
            {
                source_configuration.sampler->recordPidAcquired(process->getPid());
            }
            catch (...)
            {
                tryLogCurrentException("ShellCommandSource");
            }
        }
    }
    else
    {
        command_config.collect_resource_usage = (source_configuration.sampler != nullptr);
        if (configuration.execute_direct)
            process = ShellCommand::executeDirect(command_config);
        else
            process = ShellCommand::execute(command_config);

        /// Record the child pid so sampleExecutablePeak can walk the subtree
        /// during IO. No-op when sampler is null.
        if (source_configuration.sampler)
            source_configuration.sampler->recordExecutablePid(process->getPid());
    }

    VectorWithMemoryTracking<ShellCommandSource::SendDataTask> tasks;
    tasks.reserve(input_pipes.size());

    for (size_t i = 0; i < input_pipes.size(); ++i)
    {
        WriteBufferFromFile * write_buffer = nullptr;

        if (i == 0)
        {
            write_buffer = &process->in;
        }
        else
        {
            int descriptor = static_cast<int>(i) + 2;
            auto it = process->write_fds.find(descriptor);
            if (it == process->write_fds.end())
                throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Process does not contain descriptor to write {}", descriptor);

            write_buffer = &it->second;
        }

        int write_buffer_fd = write_buffer->getFD();
        /// Only the primary stdin pipe (i == 0) contributes to InputBytes.
        /// Additional write descriptors carry side-channel data that isn't
        /// part of the UDF's observable input.
        UDFProcessSubtreeSampler * write_sampler = (i == 0) ? source_configuration.sampler.get() : nullptr;
        auto timeout_write_buffer
            = std::make_shared<TimeoutWriteBufferFromFileDescriptor>(write_buffer_fd, configuration.command_write_timeout_milliseconds, write_sampler);

        input_pipes[i].resize(1);

        /// A process gets no input for an empty input query, as before: the block without rows that the `Native` format writes
        /// for an empty result would not pass through `SendingChunkHeaderTransform`, so it would come without its row count.
        auto format_settings = getFormatSettings(context);
        format_settings.native.write_header_for_empty_result = false;
        auto out = context->getOutputFormat(
            configuration.format, *timeout_write_buffer, materializeBlock(input_pipes[i].getHeader()), format_settings);
        out->setAutoFlush();

        if (configuration.send_chunk_header)
        {
            /// We cannot use timeout_write_buffer directly since the output format may wrap the buffer, so we need to use a wrapper
            auto transform = std::make_shared<SendingChunkHeaderTransform>(input_pipes[i].getSharedHeader(), *out->getWriteBufferPtr());
            input_pipes[i].addTransform(std::move(transform));
        }

        if (!configuration.module_symbols.empty())
        {
            if (source_configuration.module_call.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A call of module {} names no symbol", command);
            auto transform = std::make_shared<SendingModuleCallTransform>(
                input_pipes[i].getSharedHeader(), *out->getWriteBufferPtr(), source_configuration.module_call);
            input_pipes[i].addTransform(std::move(transform));
        }

        auto num_streams = input_pipes[i].maxParallelStreams();
        auto pipeline = std::make_shared<QueryPipeline>(std::move(input_pipes[i]));
        pipeline->setNumThreads(num_streams);
        pipeline->complete(std::move(out));

        ShellCommandSource::SendDataTask task = [pipeline, timeout_write_buffer, write_buffer, is_executable_pool]()
        {
            CompletedPipelineExecutor executor(*pipeline);
            executor.execute();

            timeout_write_buffer->finalize();
            (*timeout_write_buffer).reset();

            if (!is_executable_pool)
            {
                write_buffer->close();
            }
        };

        tasks.emplace_back(std::move(task));
    }

    auto source = std::make_unique<ShellCommandSource>(
        context,
        configuration.format,
        configuration.command_read_timeout_milliseconds,
        configuration.stderr_reaction,
        configuration.check_exit_code,
        std::make_shared<const Block>(std::move(sample_block)),
        std::move(process),
        std::move(tasks),
        source_configuration,
        std::move(process_holder),
        process_pool);

    return Pipe(std::move(source));
}

ColumnPtr ShellCommandSourceCoordinator::executeOverSharedMemory(
    const std::string & command,
    const VectorWithMemoryTracking<std::string> & arguments,
    const Block & arguments_block,
    const DataTypePtr & result_type,
    ContextPtr context,
    const ShellCommandSourceConfiguration & source_configuration)
{
    if (!process_pool || configuration.format != "ColumnBinary")
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Shared memory transport needs an executable pool in the ColumnBinary format");

    ShellCommand::Config command_config(command);
    command_config.arguments = arguments;
    command_config.terminate_in_destructor_strategy
        = ShellCommand::DestructorStrategy{true /*terminate_in_destructor*/, SIGTERM, configuration.command_termination_timeout_seconds};
    command_config.register_in_udf_process_registry = configuration.is_user_defined_function;

    if (!configuration.module_symbols.empty() && source_configuration.module_call.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A call of module {} names no symbol", command);

    /// The builder runs only inside this coordinator's methods, which outlive it.
    std::unique_ptr<ShellCommandHolder> process_holder;
    bool borrowed = process_pool->tryBorrowObject(
        process_holder,
        [this, command_config]()
        {
            ShellCommandHolder::ShellCommandBuilderFunc func = [this, command_config](ShellCommandHolder & holder)
            {
                return startPoolProcess(command_config, holder);
            };
            return std::make_unique<ShellCommandHolder>(std::move(func));
        },
        configuration.max_command_execution_time_seconds * 1000);

    if (source_configuration.sampler)
        source_configuration.sampler->recordPoolWaitDone();

    if (!borrowed)
        throw Exception(
            ErrorCodes::TIMEOUT_EXCEEDED,
            "Could not get process from pool, max command execution timeout exceeded {} seconds",
            configuration.max_command_execution_time_seconds);

    /// A process that failed an exchange may have left the region or its pipes in any state, so it
    /// is not returned: the holder goes back empty and the next borrower starts a new process.
    std::unique_ptr<ShellCommand> process;
    SCOPE_EXIT_SAFE({
        if (process)
            process_holder->returnCommand(std::move(process));
        else
            process_holder->shared_memory.reset();
        process_pool->returnObject(std::move(process_holder));
    });

    auto spawned = process_holder->buildCommand();
    SharedMemoryRegion & region = *process_holder->shared_memory;

    if (source_configuration.sampler)
    {
        try
        {
            source_configuration.sampler->recordPidAcquired(spawned->getPid());
        }
        catch (...)
        {
            tryLogCurrentException("ShellCommandSource");
        }
    }

    const size_t rows = arguments_block.rows();
    const size_t max_frame_bytes = context->getSettingsRef()[Setting::executable_udf_max_shared_memory_bytes];
    if (max_frame_bytes == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Setting executable_udf_max_shared_memory_bytes must be greater than 0");

    Block empty_header = arguments_block.cloneEmpty();
    /// Built once per block: `getOutputFormat` would otherwise derive them from the query settings
    /// for every format it creates.
    const std::optional<FormatSettings> format_settings = getFormatSettings(context);

    NullWriteBuffer probe_buffer;
    auto probe = context->getOutputFormat(configuration.format, probe_buffer, empty_header, format_settings);
    auto frame_size_of = [&](size_t offset, size_t length)
    {
        std::optional<uint64_t> size = probe->precomputeSerializedSize(arguments_block, offset, length);
        if (!size)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Shared memory transport cannot size the ColumnBinary frame in advance");
        return *size;
    };

    /// Sends rows [offset, offset + length) as one frame and returns the process's result column.
    auto call = [&](size_t offset, size_t length, uint64_t frame_size) -> ColumnPtr
    {
        region.reserve(frame_size);
        {
            WriteBufferFromPointer frame_buffer(reinterpret_cast<char *>(region.begin()), frame_size);
            auto out = context->getOutputFormat(configuration.format, frame_buffer, empty_header, format_settings);
            out->writeRowRange(arguments_block, offset, length);
            out->finalize();
            frame_buffer.cancel();
        }

        std::string request;
        appendLittleEndian(request, static_cast<UInt64>(region.size()));
        appendLittleEndian(request, static_cast<UInt64>(frame_size));
        if (!configuration.module_symbols.empty())
        {
            appendLittleEndian(request, UInt64{encodeModuleCallHeader(source_configuration.module_call, MODULE_CALL_CHAIN)});
            appendModuleChainIndexes(request, source_configuration.module_call);
        }
        exchangeControlMessage(
            spawned->in.getFD(), reinterpret_cast<uint8_t *>(request.data()), request.size(), configuration.command_write_timeout_milliseconds, true);
        if (source_configuration.sampler)
            source_configuration.sampler->recordInputBytes(frame_size);

        uint64_t reply[2] = {};
        exchangeControlMessage(spawned->out.getFD(), reinterpret_cast<uint8_t *>(reply), sizeof(reply), configuration.command_read_timeout_milliseconds, false);
        const auto [result_offset, result_size] = reply;

        region.refresh();
        if (result_offset > region.size() || result_size > region.size() - result_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Executable returned a result at [{}, {}) outside its shared memory region of {} bytes",
                result_offset, result_offset + result_size, region.size());
        if (source_configuration.sampler)
            source_configuration.sampler->recordOutputBytes(result_size);

        return ColumnBinaryWire::readColumnarOutput({region.begin() + result_offset, result_size}, result_type, length);
    };

    ColumnPtr result;
    MutableColumnPtr parts;
    if (rows == 0)
        result = result_type->createColumn();
    for (size_t offset = 0; offset < rows;)
    {
        size_t length = rows - offset;
        uint64_t frame_size = frame_size_of(offset, length);
        /// Halving converges in a few steps and never goes below one row.
        while (frame_size > max_frame_bytes && length > 1)
        {
            length /= 2;
            frame_size = frame_size_of(offset, length);
        }

        ColumnPtr part = call(offset, length, frame_size);
        if (length == rows)
        {
            result = std::move(part);
            break;
        }
        if (!parts)
        {
            parts = result_type->createColumn();
            parts->reserve(rows);
        }
        parts->insertRangeFrom(*part, 0, part->size());
        offset += length;
        if (offset == rows)
            result = std::move(parts);
    }

    if (source_configuration.sampler)
    {
        try
        {
            source_configuration.sampler->recordReleased();
        }
        catch (...)
        {
            tryLogCurrentException("ShellCommandSource");
        }
    }

    process = std::move(spawned);
    return result;
}

}

#endif
