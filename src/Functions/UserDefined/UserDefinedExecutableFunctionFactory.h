#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>

#include <Core/Field.h>
#include <Core/Types.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class UserDefinedExecutableFunctionFactory
{
public:
    using Creator = std::function<FunctionOverloadResolverPtr(ContextPtr)>;

    static UserDefinedExecutableFunctionFactory & instance();

    static FunctionOverloadResolverPtr get(const String & function_name, ContextPtr context, Array parameters = {});

    static FunctionOverloadResolverPtr tryGet(const String & function_name, ContextPtr context, Array parameters = {});

    static bool has(const String & function_name, ContextPtr context);

    /// Returns the `deterministic` flag from the configuration of a loaded function, or `std::nullopt`
    /// if there is no such function. Unlike `tryGet`, it does not construct the function, so it works
    /// for a function that declares command parameters without knowing their values.
    static std::optional<bool> tryGetIsDeterministic(const String & function_name, ContextPtr context);

    static VectorWithMemoryTracking<String> getRegisteredNames(ContextPtr context);

    /// Fuses `outer(inner(...), constants...)`, two functions of one module, into one function that runs
    /// both in one call of the module's process. Either may itself be such a fusion. The result takes
    /// the inner function's arguments followed by the outer function's other arguments, and returns the
    /// outer function's result. Returns nullptr if the two are not functions of one module that can be
    /// fused, or if the module's process does not run that chain.
    static FunctionOverloadResolverPtr tryFuseModuleCalls(const FunctionBasePtr & inner, const FunctionBasePtr & outer, ContextPtr context);

};

}
