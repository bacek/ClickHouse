#include <Analyzer/Passes/FuseExecutableUserDefinedFunctionsPass.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Core/Settings.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Interpreters/Context.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace Setting
{
    extern const SettingsBool executable_udf_fuse_module_calls;
}

namespace
{

class FuseExecutableUserDefinedFunctionsVisitor : public InDepthQueryTreeVisitorWithContext<FuseExecutableUserDefinedFunctionsVisitor>
{
public:
    using Base = InDepthQueryTreeVisitorWithContext<FuseExecutableUserDefinedFunctionsVisitor>;
    using Base::Base;

    /// Post-order: the inner call is already fused, if it could be, when its outer call is visited.
    void leaveImpl(QueryTreeNodePtr & node)
    {
        auto * outer = node->as<FunctionNode>();
        if (!outer || !outer->isOrdinaryCall() || !outer->getFunction())
            return;

        const auto & outer_arguments = outer->getArguments().getNodes();
        if (outer_arguments.empty())
            return;

        auto * inner = outer_arguments.front()->as<FunctionNode>();
        if (!inner || !inner->isOrdinaryCall() || !inner->getFunction())
            return;

        for (size_t i = 1; i < outer_arguments.size(); ++i)
            if (!outer_arguments[i]->as<ConstantNode>())
                return;

        auto resolver = UserDefinedExecutableFunctionFactory::tryFuseModuleCalls(inner->getFunction(), outer->getFunction(), getContext());
        if (!resolver)
            return;

        /// Resolving names the node after the fused function, as `outer(inner)`.
        auto fused = std::make_shared<FunctionNode>(outer->getFunctionName());
        auto & fused_arguments = fused->getArguments().getNodes();
        fused_arguments = inner->getArguments().getNodes();
        fused_arguments.insert(fused_arguments.end(), outer_arguments.begin() + 1, outer_arguments.end());
        auto function = resolver->build(fused->getArgumentColumns());

        if (!function->getResultType()->equals(*outer->getResultType()))
        {
            LOG_DEBUG(getLogger("FuseExecutableUserDefinedFunctions"),
                "Not fusing {}: the fused call returns {}, the nesting {}",
                function->getName(), function->getResultType()->getName(), outer->getResultType()->getName());
            return;
        }

        LOG_DEBUG(getLogger("FuseExecutableUserDefinedFunctions"), "Fusing {}", function->getName());
        fused->resolveAsFunction(std::move(function));
        if (node->hasAlias())
            fused->setAlias(node->getAlias());
        node = std::move(fused);
    }
};

}

void FuseExecutableUserDefinedFunctionsPass::run(QueryTreeNodePtr & query_tree_node, ContextPtr context)
{
    if (!context->getSettingsRef()[Setting::executable_udf_fuse_module_calls])
        return;
    FuseExecutableUserDefinedFunctionsVisitor visitor(std::move(context));
    visitor.visit(query_tree_node);
}

}
