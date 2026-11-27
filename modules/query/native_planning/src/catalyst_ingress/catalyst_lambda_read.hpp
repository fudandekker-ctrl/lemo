// Bound-LP validation adapted from Spark 4.0.1 higherOrderFunctions.scala,
// fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include <stdexcept>
#include <vector>

namespace lemo::native_read_detail {
using LambdaParameter = execution::PlanningBorrow<const catalyst::NamedLambdaVariable>;
struct LambdaReadScope {
    const LambdaReadScope *parent = nullptr;
    std::vector<LambdaParameter> parameters;

    void validate(const LambdaParameter &variable) const {
        for (auto scope = this; scope; scope = scope->parent) {
            for (const auto &parameter : scope->parameters) {
                if (parameter->expr_id() != variable->expr_id()) continue;
                if (!parameter->data_type().EqualsIncludingCollation(variable->data_type()) ||
                    parameter->nullable() != variable->nullable() ||
                    !catalyst::same_type_annotations(parameter->type_annotations(), variable->type_annotations()))
                    throw std::invalid_argument("native read lambda reference differs from its lexical parameter");
                return;
            }
        }
        throw std::invalid_argument("native read lambda variable escapes its lexical scope");
    }
};

inline execution::PlanningBorrow<const catalyst::HigherOrderFunction>
native_read_higher_order(const catalyst::Expression::Ptr &expression) {
    auto access = execution::CurrentAccess::get();
    if (!access.cast<const catalyst::ArrayTransform>(expression) &&
        !access.cast<const catalyst::ArraySort>(expression) &&
        !access.cast<const catalyst::ArrayFilter>(expression) &&
        !access.cast<const catalyst::ArrayExists>(expression) &&
        !access.cast<const catalyst::ArrayForAll>(expression) &&
        !access.cast<const catalyst::ArrayAggregate>(expression) &&
        !access.cast<const catalyst::ZipWith>(expression) &&
        !access.cast<const catalyst::MapZipWith>(expression) &&
        !access.cast<const catalyst::MapFilter>(expression) &&
        !access.cast<const catalyst::TransformKeys>(expression) &&
        !access.cast<const catalyst::TransformValues>(expression)) return {};
    return access.cast<const catalyst::HigherOrderFunction>(expression);
}

inline LambdaReadScope make_lambda_read_scope(
        const execution::PlanningBorrow<const catalyst::HigherOrderFunction> &higher,
        size_t function_index, const LambdaReadScope *parent) {
    auto access = execution::CurrentAccess::get();
    if (!higher->resolved() || higher->check_input_data_types().is_failure())
        throw std::invalid_argument("native read requires a resolved higher-order expression with valid input types");
    const auto selected = higher->functions().at(function_index);
    const auto lambda = access.cast<const catalyst::LambdaFunction>(selected);
    if (!lambda) throw std::invalid_argument("native read requires an actual bound LambdaFunction");
    LambdaReadScope scope{parent, {}};
    for (const auto &argument : lambda->arguments()) {
        const auto parameter = access.cast<const catalyst::NamedLambdaVariable>(argument);
        if (!parameter) throw std::invalid_argument("native read lambda parameter is not a NamedLambdaVariable");
        for (const auto &existing : scope.parameters)
            if (existing->expr_id() == parameter->expr_id())
                throw std::invalid_argument("native read lambda parameters share an ExprId");
        scope.parameters.push_back(parameter);
    }
    // Reuse each source node's existing bindInternal argument contract. This
    // callback only checks metadata; it neither resolves names nor evaluates
    // data, and the fresh wrapper is not installed into the input plan.
    (void)higher->bind([&](const catalyst::Expression::Ptr &function,
            const catalyst::HigherOrderFunction::ArgumentTypes &expected) {
        if (function != selected) return access.cast<const catalyst::LambdaFunction>(function);
        if (expected.size() != scope.parameters.size())
            throw std::invalid_argument("native read lambda arity differs from its higher-order input");
        for (size_t i = 0; i < expected.size(); ++i) {
            const auto &parameter = scope.parameters[i];
            if (!parameter->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                (expected[i].second && !parameter->nullable()) ||
                !catalyst::same_type_annotations(parameter->type_annotations(), expected[i].first.annotations))
                throw std::invalid_argument("native read lambda parameter type/NULL facts differ from its input");
        }
        // Conservative nullable parameters remain legal, including the key
        // variables made by NormalizeFloatingNumbers' TransformValues branch.
        return lambda;
    });
    return scope;
}
} // namespace lemo::native_read_detail
