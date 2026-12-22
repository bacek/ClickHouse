#pragma once

#include <vector>
#include <string>

#include <DataTypes/IDataType.h>
#include <Interpreters/IExternalLoadable.h>
#include <Processors/Sources/ShellCommandSource.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

struct UserDefinedExecutableFunctionArgument
{
    DataTypePtr type;
    String name;
};

struct UserDefinedExecutableFunctionParameter
{
    String name;
    DataTypePtr type;
};

struct UserDefinedExecutableFunctionConfiguration
{
    std::string name;
    std::string command;
    VectorWithMemoryTracking<std::string> command_arguments;
    String command_working_directory;
    VectorWithMemoryTracking<UserDefinedExecutableFunctionArgument> arguments;
    VectorWithMemoryTracking<UserDefinedExecutableFunctionParameter> parameters;
    DataTypePtr result_type;
    String result_name;
    bool is_deterministic;
    /// See IFunctionBase::isSpatialPredicate and IFunctionBase::getSpatialExpandArg.
    bool is_spatial_predicate = false;
    int spatial_expand_arg = -1;
    /// Set for a function of a module: what a call runs, as indexes into the module's
    /// `ShellCommandSourceCoordinator::Configuration::module_symbols`. One index for a function of the
    /// configuration, several for a chain of them fused into one call, innermost first.
    std::vector<UInt32> module_call = {};
};

class UserDefinedExecutableFunction final : public IExternalLoadable
{
public:

    UserDefinedExecutableFunction(
        const UserDefinedExecutableFunctionConfiguration & configuration_,
        std::shared_ptr<ShellCommandSourceCoordinator> coordinator_,
        const ExternalLoadableLifetime & lifetime_);

    const ExternalLoadableLifetime & getLifetime() const override
    {
        return lifetime;
    }

    std::string getLoadableName() const override
    {
        return configuration.name;
    }

    bool supportUpdates() const override
    {
        return true;
    }

    bool isModified() const override
    {
        return true;
    }

    std::shared_ptr<IExternalLoadable> clone() const override
    {
        /// Rebuild the coordinator so a reload starts a fresh process pool instead of
        /// reusing pooled children that still run the previous version of the script.
        /// A module's pool is shared with its other functions, so it is kept: the loader
        /// replaces it when the module's configuration or executable changes.
        if (!configuration.module_call.empty())
            return std::make_shared<UserDefinedExecutableFunction>(configuration, coordinator, lifetime);
        return std::make_shared<UserDefinedExecutableFunction>(
            configuration,
            std::make_shared<ShellCommandSourceCoordinator>(coordinator->getConfiguration()),
            lifetime);
    }

    const UserDefinedExecutableFunctionConfiguration & getConfiguration() const
    {
        return configuration;
    }

    std::shared_ptr<ShellCommandSourceCoordinator> getCoordinator() const
    {
        return coordinator;
    }

    std::shared_ptr<UserDefinedExecutableFunction> shared_from_this()
    {
        return std::static_pointer_cast<UserDefinedExecutableFunction>(IExternalLoadable::shared_from_this());
    }

    std::shared_ptr<const UserDefinedExecutableFunction> shared_from_this() const
    {
        return std::static_pointer_cast<const UserDefinedExecutableFunction>(IExternalLoadable::shared_from_this());
    }

private:
    UserDefinedExecutableFunctionConfiguration configuration;
    std::shared_ptr<ShellCommandSourceCoordinator> coordinator;
    ExternalLoadableLifetime lifetime;
};

}
