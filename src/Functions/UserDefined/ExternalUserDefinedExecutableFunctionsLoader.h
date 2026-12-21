#pragma once

#include <map>
#include <memory>
#include <mutex>

#include <Interpreters/Context_fwd.h>
#include <Interpreters/ExternalLoader.h>
#include <Functions/UserDefined/UserDefinedExecutableFunction.h>

namespace DB
{

class IExternalLoaderConfigRepository;

/// Manages external user-defined functions.
class ExternalUserDefinedExecutableFunctionsLoader : public ExternalLoader, WithContext
{
public:

    using UserDefinedExecutableFunctionPtr = std::shared_ptr<const UserDefinedExecutableFunction>;

    /// External user-defined functions will be loaded immediately and then will be updated in separate thread, each 'reload_period' seconds.
    explicit ExternalUserDefinedExecutableFunctionsLoader(ContextPtr global_context_);

    [[nodiscard]] UserDefinedExecutableFunctionPtr getUserDefinedFunction(const std::string & user_defined_function_name) const;

    [[nodiscard]] UserDefinedExecutableFunctionPtr tryGetUserDefinedFunction(const std::string & user_defined_function_name) const;

    void reloadFunction(const std::string & user_defined_function_name) const;

protected:
    [[nodiscard]] LoadableMutablePtr createObject(const std::string & name,
        const Poco::Util::AbstractConfiguration & config,
        const std::string & key_in_config,
        const std::string & repository_name,
        const std::string & config_file_path) const override;

    /// Compares the `<module>` a function belongs to as well as the function's own node.
    [[nodiscard]] bool isSameObjectConfiguration(
        const Poco::Util::AbstractConfiguration & old_config, const String & old_key_in_config,
        const Poco::Util::AbstractConfiguration & new_config, const String & new_key_in_config) const override;

private:
    struct ModuleCoordinator
    {
        std::shared_ptr<ShellCommandSourceCoordinator> coordinator;
        /// One flag per symbol of the module: whether its executable can run it.
        std::vector<UInt8> accepted_symbols;
    };

    /// Returns the process pool of a module, shared by all its functions. A new one is created, and its
    /// executable asked which symbols it can run, when the module's description or its executable on
    /// disk changed, or when no function holds the previous one any more.
    ModuleCoordinator getModuleCoordinator(
        const String & config_file_path,
        const String & module_name,
        const String & module_description,
        const String & command,
        const VectorWithMemoryTracking<String> & arguments,
        const ShellCommandSourceCoordinator::Configuration & coordinator_configuration) const;

    struct CachedModule
    {
        String module_description;
        String executable;
        std::weak_ptr<ShellCommandSourceCoordinator> coordinator;
        std::vector<UInt8> accepted_symbols;
    };

    mutable std::mutex modules_mutex;
    /// Keyed by configuration file path and module name.
    mutable std::map<std::pair<String, String>, CachedModule> modules;
};

}
