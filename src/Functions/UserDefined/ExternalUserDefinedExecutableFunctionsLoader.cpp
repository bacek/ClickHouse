#include <Functions/UserDefined/ExternalUserDefinedExecutableFunctionsLoader.h>

#include <Core/UUID.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <boost/algorithm/string/split.hpp>
#include <Common/StringUtils.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/filesystemHelpers.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypeFactory.h>

#include <Functions/UserDefined/UserDefinedExecutableFunction.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/FunctionFactory.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>

#include <filesystem>


namespace DB
{
namespace Setting
{
    extern const SettingsSeconds max_execution_time;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int FUNCTION_ALREADY_EXISTS;
    extern const int UNSUPPORTED_METHOD;
    extern const int TYPE_MISMATCH;
}

namespace
{
    /** Extract parameters from command and replace them with parameter names placeholders.
      * Example: test_script.py {parameter_name: UInt64}
      * After run function: test_script.py {parameter_name}
      */
    VectorWithMemoryTracking<UserDefinedExecutableFunctionParameter> extractParametersFromCommand(String & command_value)
    {
        VectorWithMemoryTracking<UserDefinedExecutableFunctionParameter> parameters;
        UnorderedMapWithMemoryTracking<std::string_view, DataTypePtr> parameter_name_to_type;

        size_t previous_parameter_match_position = 0;
        while (true)
        {
            auto start_parameter_pos = command_value.find('{', previous_parameter_match_position);
            if (start_parameter_pos == std::string::npos)
                break;

            auto end_parameter_pos = command_value.find('}', start_parameter_pos);
            if (end_parameter_pos == std::string::npos)
                break;

            previous_parameter_match_position = start_parameter_pos + 1;

            auto semicolon_pos = command_value.find(':', start_parameter_pos);
            if (semicolon_pos == std::string::npos)
                break;
            if (semicolon_pos > end_parameter_pos)
                continue;

            std::string parameter_name(command_value.data() + start_parameter_pos + 1, command_value.data() + semicolon_pos);
            trim(parameter_name);

            bool is_identifier = std::all_of(parameter_name.begin(), parameter_name.end(), [](char character)
            {
                return isWordCharASCII(character);
            });

            if (parameter_name.empty() || !is_identifier)
                continue;

            std::string data_type_name(command_value.data() + semicolon_pos + 1, command_value.data() + end_parameter_pos);
            trim(data_type_name);

            if (data_type_name.empty())
                continue;

            DataTypePtr parameter_data_type = DataTypeFactory::instance().get(data_type_name);
            auto parameter_name_to_type_it = parameter_name_to_type.find(parameter_name);
            if (parameter_name_to_type_it != parameter_name_to_type.end() && !parameter_data_type->equals(*parameter_name_to_type_it->second))
                throw Exception(ErrorCodes::TYPE_MISMATCH,
                    "Multiple parameters with same name {} does not have same type. Expected {}. Actual {}",
                    parameter_name,
                    parameter_name_to_type_it->second->getName(),
                    parameter_data_type->getName());

            size_t replace_size = end_parameter_pos - start_parameter_pos - 1;
            command_value.replace(start_parameter_pos + 1, replace_size, parameter_name);
            previous_parameter_match_position = start_parameter_pos + parameter_name.size();

            if (parameter_name_to_type_it == parameter_name_to_type.end())
            {
                parameters.emplace_back(UserDefinedExecutableFunctionParameter{std::move(parameter_name), std::move(parameter_data_type)});
                auto & last_parameter = parameters.back();
                parameter_name_to_type.emplace(last_parameter.name, last_parameter.type);
            }
        }

        return parameters;
    }

    String getDynamicFunctionWorkingDirectory(const ContextPtr & context, const String & config_file_path, const String & function_name)
    {
        if (config_file_path.empty())
            return {};

        String dynamic_path = context->getDynamicUserDefinedExecutableFunctionsPath();
        if (dynamic_path.empty())
            return {};
        if (!dynamic_path.ends_with('/'))
            dynamic_path.push_back('/');

        if (!fileOrSymlinkPathStartsWith(config_file_path, dynamic_path))
            return {};

        auto config_path = std::filesystem::path(config_file_path);
        const String extension = config_path.extension().string();
        if (extension != ".xml" && extension != ".yaml")
            return {};

        const String metadata_path = config_path.replace_extension(".workdir").string();
        if (!std::filesystem::exists(metadata_path))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Dynamic executable user defined function '{}' config '{}' has no working directory metadata '{}'",
                function_name,
                config_file_path,
                metadata_path);

        String directory_name;
        ReadBufferFromFile in(metadata_path);
        readStringUntilEOF(directory_name, in);

        UUID uuid;
        if (directory_name.empty() || !tryParseUUID({reinterpret_cast<const UInt8 *>(directory_name.data()), directory_name.size()}, uuid))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid dynamic executable user defined function working directory name '{}' for function '{}'",
                directory_name,
                function_name);

        return dynamic_path + directory_name;
    }

    /// Settings of a function's process. A function of a module takes them from the module.
    constexpr const char * MODULE_PROCESS_SETTINGS[] = {
        "type", "command", "execute_direct", "format", "transport", "pool_size", "max_command_execution_time",
        "send_chunk_header", "command_termination_timeout", "command_read_timeout", "command_write_timeout",
        "command_pipe_capacity", "stderr_reaction", "check_exit_code"};

    /// Returns the key of the `<module>` node named `module_name` in a functions configuration file.
    String findModuleKey(const Poco::Util::AbstractConfiguration & config, const String & module_name, const String & function_name)
    {
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(keys);
        std::optional<String> found;
        for (const auto & key : keys)
        {
            if (!startsWith(key, "module") || config.getString(key + ".name", "") != module_name)
                continue;
            if (found)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Module {} is defined twice in the configuration of function {}", module_name, function_name);
            found = key;
        }
        if (!found)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Function {} belongs to module {}, which is not defined in its configuration file", function_name, module_name);
        return *found;
    }

    /// Returns the symbols of all functions of a module in a configuration file, sorted and without
    /// duplicates: a symbol's index in this list is how a call names it.
    Strings collectModuleSymbols(const Poco::Util::AbstractConfiguration & config, const String & module_name)
    {
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(keys);
        Strings symbols;
        for (const auto & key : keys)
            if (startsWith(key, "function") && config.getString(key + ".module", "") == module_name)
                symbols.push_back(config.getString(key + ".symbol", config.getString(key + ".name", "")));
        std::ranges::sort(symbols);
        symbols.erase(std::unique(symbols.begin(), symbols.end()), symbols.end());
        return symbols;
    }

    void describeConfigurationNode(const Poco::Util::AbstractConfiguration & config, const String & key, String & out)
    {
        Poco::Util::AbstractConfiguration::Keys children;
        config.keys(key, children);
        if (children.empty())
        {
            out += key + '=' + config.getString(key, "") + '\n';
            return;
        }
        for (const auto & child : children)
            describeConfigurationNode(config, key + '.' + child, out);
    }

    /// Everything that makes a module's processes what they are: its node and the symbol table they
    /// are given. Functions of a module are reloaded, and the module gets new processes, when it changes.
    String describeModule(const Poco::Util::AbstractConfiguration & config, const String & module_key, const Strings & symbols)
    {
        String description;
        describeConfigurationNode(config, module_key, description);
        description += "symbols=";
        for (const auto & symbol : symbols)
            description += symbol + ',';
        return description;
    }

    /// Identifies the version of an executable on disk, so that a reload starts new processes for a new binary.
    String describeExecutable(const String & path)
    {
        std::error_code error;
        auto modified = std::filesystem::last_write_time(path, error);
        if (error)
            return {};
        auto size = std::filesystem::file_size(path, error);
        return fmt::format("{}:{}", modified.time_since_epoch().count(), error ? 0 : size);
    }
}

ExternalUserDefinedExecutableFunctionsLoader::ExternalUserDefinedExecutableFunctionsLoader(ContextPtr global_context_)
    : ExternalLoader("external user defined function", getLogger("ExternalUserDefinedExecutableFunctionsLoader"))
    , WithContext(global_context_)
{
    setConfigSettings({"function", "name", "database", "uuid", {"module"}});
    enableAsyncLoading(false);
    if (getContext()->getApplicationType() == Context::ApplicationType::SERVER)
        enablePeriodicUpdates(true);
    enableAlwaysLoadEverything(true);
}

ExternalUserDefinedExecutableFunctionsLoader::UserDefinedExecutableFunctionPtr ExternalUserDefinedExecutableFunctionsLoader::getUserDefinedFunction(const std::string & user_defined_function_name) const
{
    return std::static_pointer_cast<const UserDefinedExecutableFunction>(load(user_defined_function_name));
}

ExternalUserDefinedExecutableFunctionsLoader::UserDefinedExecutableFunctionPtr ExternalUserDefinedExecutableFunctionsLoader::tryGetUserDefinedFunction(const std::string & user_defined_function_name) const
{
    return std::static_pointer_cast<const UserDefinedExecutableFunction>(tryLoad(user_defined_function_name));
}

bool ExternalUserDefinedExecutableFunctionsLoader::isSameObjectConfiguration(
    const Poco::Util::AbstractConfiguration & old_config, const String & old_key_in_config,
    const Poco::Util::AbstractConfiguration & new_config, const String & new_key_in_config) const
{
    if (!ExternalLoader::isSameObjectConfiguration(old_config, old_key_in_config, new_config, new_key_in_config))
        return false;

    const String module_name = new_config.getString(new_key_in_config + ".module", "");
    if (module_name.empty())
        return true;

    /// The function's own node is unchanged, so it names the same module in both versions.
    auto describe = [&](const Poco::Util::AbstractConfiguration & config, const String & key_in_config) -> String
    {
        try
        {
            return describeModule(config, findModuleKey(config, module_name, key_in_config), collectModuleSymbols(config, module_name));
        }
        catch (const Exception &)
        {
            /// A missing or duplicated module: `createObject` reports it when the function is reloaded.
            return {};
        }
    };
    String old_description = describe(old_config, old_key_in_config);
    return !old_description.empty() && old_description == describe(new_config, new_key_in_config);
}

ExternalUserDefinedExecutableFunctionsLoader::ModuleCoordinator ExternalUserDefinedExecutableFunctionsLoader::getModuleCoordinator(
    const String & config_file_path,
    const String & module_name,
    const String & module_description,
    const String & command,
    const VectorWithMemoryTracking<String> & arguments,
    const ShellCommandSourceCoordinator::Configuration & coordinator_configuration) const
{
    const String executable = describeExecutable(command);

    std::lock_guard lock(modules_mutex);
    auto & cached = modules[{config_file_path, module_name}];
    if (auto coordinator = cached.coordinator.lock();
        coordinator && cached.module_description == module_description && cached.executable == executable)
        return {coordinator, cached.accepted_symbols};

    auto coordinator = std::make_shared<ShellCommandSourceCoordinator>(coordinator_configuration);
    auto accepted_symbols = coordinator->probeModuleSymbols(command, arguments);
    cached = {module_description, executable, coordinator, accepted_symbols};
    return {coordinator, std::move(accepted_symbols)};
}

void ExternalUserDefinedExecutableFunctionsLoader::reloadFunction(const std::string & user_defined_function_name) const
{
    loadOrReload(user_defined_function_name);
}

ExternalLoader::LoadableMutablePtr ExternalUserDefinedExecutableFunctionsLoader::createObject(const std::string & name,
    const Poco::Util::AbstractConfiguration & config,
    const std::string & key_in_config,
    const std::string &,
    const std::string & config_file_path) const
{
    if (FunctionFactory::instance().hasNameOrAlias(name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The function '{}' already exists", name);

    if (AggregateFunctionFactory::instance().hasNameOrAlias(name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The aggregate function '{}' already exists", name);

    if (WindowFunctionFactory::instance().hasNameOrAlias(name))
        throw Exception(ErrorCodes::FUNCTION_ALREADY_EXISTS, "The window function '{}' already exists", name);

    /// A function of a module takes everything about its process from the module's node.
    const String module_name = config.getString(key_in_config + ".module", "");
    String process_key = key_in_config;
    if (!module_name.empty())
    {
        for (const auto * process_setting : MODULE_PROCESS_SETTINGS)
            if (config.has(key_in_config + "." + process_setting))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Function {} belongs to module {}, so '{}' must be set on the module", name, module_name, process_setting);
        process_key = findModuleKey(config, module_name, name);
    }

    String type = config.getString(process_key + ".type", module_name.empty() ? "" : "executable_pool");

    bool is_executable_pool = false;

    if (type == "executable")
        is_executable_pool = false;
    else if (type == "executable_pool")
        is_executable_pool = true;
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Wrong user defined function type expected 'executable' or 'executable_pool' actual {}",
            type);

    bool execute_direct = config.getBool(process_key + ".execute_direct", true);

    String command_value = config.getString(process_key + ".command");
    String command_working_directory;
    if (execute_direct && module_name.empty())
        command_working_directory = getDynamicFunctionWorkingDirectory(getContext(), config_file_path, name);
    VectorWithMemoryTracking<UserDefinedExecutableFunctionParameter> parameters = extractParametersFromCommand(command_value);

    if (!execute_direct && !parameters.empty())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Parameters are not supported if executable user defined function is not direct");

    VectorWithMemoryTracking<String> command_arguments;

    if (execute_direct)
    {
        boost::split(command_arguments, command_value, [](char c) { return c == ' '; });

        command_value = std::move(command_arguments[0]);
        command_arguments.erase(command_arguments.begin());
    }

    String format = config.getString(process_key + ".format");
    DataTypePtr result_type = DataTypeFactory::instance().get(config.getString(key_in_config + ".return_type"));
    String result_name = "result";
    if (config.has(key_in_config + ".return_name"))
        result_name = config.getString(key_in_config + ".return_name");

    bool is_deterministic = config.getBool(key_in_config + ".deterministic", false);
    bool is_spatial_predicate = config.getBool(key_in_config + ".is_spatial_predicate", false);
    int spatial_expand_arg = config.getInt(key_in_config + ".spatial_expand_arg", -1);

    bool send_chunk_header = config.getBool(process_key + ".send_chunk_header", false);
    size_t command_termination_timeout_seconds = config.getUInt64(process_key + ".command_termination_timeout", 10);
    size_t command_read_timeout_milliseconds = config.getUInt64(process_key + ".command_read_timeout", 10000);
    size_t command_write_timeout_milliseconds = config.getUInt64(process_key + ".command_write_timeout", 10000);
    size_t command_pipe_capacity = config.getUInt64(process_key + ".command_pipe_capacity", 0);
    ExternalCommandStderrReaction stderr_reaction
        = parseExternalCommandStderrReaction(config.getString(process_key + ".stderr_reaction", "log_last"));
    bool check_exit_code = config.getBool(process_key + ".check_exit_code", true);

    String transport = config.getString(process_key + ".transport", "pipe");
    if (transport != "pipe" && transport != "shared_memory")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown transport '{}' of function {}, expected 'pipe' or 'shared_memory'", transport, name);
    bool shared_memory_transport = transport == "shared_memory";
    if (shared_memory_transport && (!is_executable_pool || format != "ColumnBinary" || send_chunk_header))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Function {}: the shared_memory transport needs type executable_pool and format ColumnBinary, without send_chunk_header",
            name);

    size_t pool_size = 0;
    size_t max_command_execution_time = 0;

    if (is_executable_pool)
    {
        pool_size = config.getUInt64(process_key + ".pool_size", 16);
        max_command_execution_time = config.getUInt64(process_key + ".max_command_execution_time", 10);

        size_t max_execution_time_seconds = static_cast<size_t>(getContext()->getSettingsRef()[Setting::max_execution_time].totalSeconds());
        if (max_execution_time_seconds != 0 && max_command_execution_time > max_execution_time_seconds)
            max_command_execution_time = max_execution_time_seconds;
    }

    if (!module_name.empty() && (!is_executable_pool || format != "ColumnBinary" || send_chunk_header))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Module {} must have type executable_pool and format ColumnBinary, without send_chunk_header", module_name);

    ExternalLoadableLifetime lifetime;

    if (config.has(key_in_config + ".lifetime"))
        lifetime = ExternalLoadableLifetime(config, key_in_config + ".lifetime");

    VectorWithMemoryTracking<UserDefinedExecutableFunctionArgument> arguments;

    Poco::Util::AbstractConfiguration::Keys config_elems;
    config.keys(key_in_config, config_elems);

    size_t argument_number = 1;

    for (const auto & config_elem : config_elems)
    {
        if (!startsWith(config_elem, "argument"))
            continue;

        UserDefinedExecutableFunctionArgument argument;

        const auto argument_prefix = key_in_config + '.' + config_elem + '.';

        argument.type = DataTypeFactory::instance().get(config.getString(argument_prefix + "type"));

        if (config.has(argument_prefix + "name"))
            argument.name = config.getString(argument_prefix + "name");
        else
            argument.name = "c" + std::to_string(argument_number);

        ++argument_number;
        arguments.emplace_back(std::move(argument));
    }

    if (is_executable_pool && !parameters.empty())
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
            "Executable user defined functions with `executable_pool` type does not support parameters");

    UserDefinedExecutableFunctionConfiguration function_configuration
    {
        .name = name,
        .command = std::move(command_value),
        .command_arguments = std::move(command_arguments),
        .command_working_directory = std::move(command_working_directory),
        .arguments = std::move(arguments),
        .parameters = std::move(parameters),
        .result_type = std::move(result_type),
        .result_name = std::move(result_name),
        .is_deterministic = is_deterministic,
        .is_spatial_predicate = is_spatial_predicate,
        .spatial_expand_arg = spatial_expand_arg < 0 ? -1 : spatial_expand_arg,
    };

    ShellCommandSourceCoordinator::Configuration shell_command_coordinator_configration
    {
        .format = std::move(format),
        .command_termination_timeout_seconds = command_termination_timeout_seconds,
        .command_read_timeout_milliseconds = command_read_timeout_milliseconds,
        .command_write_timeout_milliseconds = command_write_timeout_milliseconds,
        .command_pipe_capacity = command_pipe_capacity,
        .stderr_reaction = stderr_reaction,
        .check_exit_code = check_exit_code,
        .pool_size = pool_size,
        .max_command_execution_time_seconds = max_command_execution_time,
        .is_executable_pool = is_executable_pool,
        .send_chunk_header = send_chunk_header,
        .execute_direct = execute_direct,
        .is_user_defined_function = true,
        .shared_memory_transport = shared_memory_transport,
    };

    if (module_name.empty())
    {
        auto coordinator = std::make_shared<ShellCommandSourceCoordinator>(shell_command_coordinator_configration);
        return std::make_shared<UserDefinedExecutableFunction>(function_configuration, std::move(coordinator), lifetime);
    }

    const String symbol = config.getString(key_in_config + ".symbol", name);
    Strings symbols = collectModuleSymbols(config, module_name);
    auto symbol_it = std::ranges::find(symbols, symbol);
    chassert(symbol_it != symbols.end());
    const auto symbol_index = static_cast<UInt32>(symbol_it - symbols.begin());
    function_configuration.module_call = {symbol_index};
    shell_command_coordinator_configration.module_symbols.assign(symbols.begin(), symbols.end());

    /// The probe runs the command at load time, so it is held to the same rule as a call: an executable
    /// run directly must be inside the user scripts folder.
    String resolved_command = function_configuration.command;
    if (execute_direct)
    {
        const String user_scripts_path = getContext()->getUserScriptsPath();
        resolved_command = (std::filesystem::path(user_scripts_path) / resolved_command).string();
        if (!fileOrSymlinkPathStartsWith(resolved_command, user_scripts_path))
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Executable file {} of module {} must be inside user scripts folder {}", function_configuration.command, module_name, user_scripts_path);
    }

    auto coordinator = getModuleCoordinator(
        config_file_path, module_name, describeModule(config, process_key, symbols), resolved_command,
        function_configuration.command_arguments, shell_command_coordinator_configration);

    if (coordinator.accepted_symbols.at(symbol_index) != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Function {}: the executable {} of module {} cannot run the symbol '{}'", name, resolved_command, module_name, symbol);

    return std::make_shared<UserDefinedExecutableFunction>(function_configuration, std::move(coordinator.coordinator), lifetime);
}

}
