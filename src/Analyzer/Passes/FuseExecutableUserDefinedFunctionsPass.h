#pragma once

#include <Analyzer/IQueryTreePass.h>

namespace DB
{

/** Rewrites `f(g(x...), c...)`, where `f` and `g` are executable UDFs of one module and `c...` are
  * constants, into one function that runs both in one call of the module's process, when that
  * process says it can run the chain. Applied bottom-up, so longer nestings fuse one level at a time.
  * See `ShellCommandSourceCoordinator::Configuration::module_symbols` for the protocol.
  */
class FuseExecutableUserDefinedFunctionsPass final : public IQueryTreePass
{
public:
    String getName() override { return "FuseExecutableUserDefinedFunctions"; }

    String getDescription() override { return "Run nested calls of functions of one executable UDF module as one call"; }

    void run(QueryTreeNodePtr & query_tree_node, ContextPtr context) override;
};

}
