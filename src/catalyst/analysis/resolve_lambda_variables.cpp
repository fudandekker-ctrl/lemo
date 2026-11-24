/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/analysis/resolve_lambda_variables.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/common/string_util.hpp>
#include <set>

namespace cspark::catalyst {
std::string ResolveLambdaVariables::canonicalize(const std::string &name) const {
    return options().case_sensitive ? name : duckdb::StringUtil::Lower(name);
}
LogicalPlan::Ptr ResolveLambdaVariables::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null lambda resolution plan");
    return plan->resolve_operators_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::HIGH_ORDER_FUNCTION) || bits.contains_pattern(TreePattern::LAMBDA_FUNCTION) ||
            bits.contains_pattern(TreePattern::LAMBDA_VARIABLE);
    }, rule_id(), [&](const Ptr &p) -> std::optional<Ptr> {
        return p->map_expressions([&](const Expression::Ptr &e) { return resolve(e, {}); });
    });
}
PlanningBorrow<const LambdaFunction> ResolveLambdaVariables::create_lambda(const Expression::Ptr &expression,
    const HigherOrderFunction::ArgumentTypes &types) const {
    const auto lambda = CurrentAccess::get().cast<const LambdaFunction>(expression);
    if (lambda && lambda->bound()) return lambda;
    if (lambda) {
        if (lambda->arguments().size() != types.size())
            throw AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH", "42K0D",
                {{"expectedNumArgs", std::to_string(lambda->arguments().size())}, {"actualNumArgs", std::to_string(types.size())}},
                expression->origin(), "Lambda argument count mismatch");
        std::set<std::string> unique;
        std::string quoted;
        for (const auto &argument : lambda->arguments()) {
            const auto name = canonicalize(argument->name());
            unique.insert(name);
            if (!quoted.empty()) quoted += ", ";
            quoted += quote_resolution_name({name});
        }
        if (unique.size() < lambda->arguments().size())
            throw AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.DUPLICATE_ARG_NAMES", "42K0D",
                {{"args", quoted}, {"caseSensitiveConfig", AnyTreeNode::quote_json("spark.sql.caseSensitive")}}, expression->origin(), "Duplicate lambda argument names");
        LambdaFunction::Arguments arguments;
        for (size_t i = 0; i < types.size(); ++i)
            arguments.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(access, lambda->arguments()[i]->name(), types[i].first.native_type,
                types[i].second, ExprId::new_expr_id(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaVariableIdentity>::make(access); }(), types[i].first.annotations); }());
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaFunction>::make(access, lambda->function(), std::move(arguments)); }();
    }
    LambdaFunction::Arguments arguments;
    for (size_t i = 0; i < types.size(); ++i)
        arguments.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<NamedLambdaVariable>::make(access, "col" + std::to_string(i), types[i].first.native_type,
            types[i].second, ExprId::new_expr_id(), [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaVariableIdentity>::make(access); }(), types[i].first.annotations); }());
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<LambdaFunction>::make(access, expression, std::move(arguments), true); }();
}
Expression::Ptr ResolveLambdaVariables::resolve(const Expression::Ptr &expression, const LambdaMap &parent) const {
    if (expression->resolved()) return expression;
    if (const auto *higher = dynamic_cast<const HigherOrderFunction *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        higher && higher->arguments_resolved() && higher->check_argument_data_types().is_success()) {
        check_subqueries(expression);
        auto bound = higher->bind([&](const Expression::Ptr &e, const HigherOrderFunction::ArgumentTypes &types) { return create_lambda(e, types); });
        return bound->map_children([&](const Expression::Ptr &e) { return resolve(e, parent); });
    }
    if (const auto *lambda = dynamic_cast<const LambdaFunction *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (!lambda->bound()) {
            check_subqueries(expression);
            return expression;
        }
        if (!lambda->hidden()) {
            auto names = parent;
            for (const auto &argument : lambda->arguments()) names.insert_or_assign(canonicalize(argument->name()), argument);
            return expression->map_children([&](const Expression::Ptr &e) { return resolve(e, names); });
        }
    }
    if (const auto *variable = dynamic_cast<const UnresolvedNamedLambdaVariable *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); variable && !variable->name_parts().empty()) {
        const auto found = parent.find(canonicalize(variable->name_parts()[0]));
        if (found == parent.end()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedAttribute>::make(access, variable->name_parts()); }();
        Expression::Ptr result = found->second;
        const auto resolver = [&](const std::string &left, const std::string &right) { return canonicalize(left) == canonicalize(right); };
        for (size_t i = 1; i < variable->name_parts().size(); ++i)
            result = ExtractValue::apply(result, [&] { auto access = CurrentAccess::get(); return NodeFactory<Literal>::make(access, duckdb::Value(variable->name_parts()[i])); }(), resolver);
        return result;
    }
    return expression->map_children([&](const Expression::Ptr &e) { return resolve(e, parent); });
}
void ResolveLambdaVariables::check_subqueries(const Expression::Ptr &expression) const {
    if (expression->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION) && !options().allow_subqueries)
        throw AnalysisException("UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.HIGHER_ORDER_FUNCTION", "0A000", {},
            CurrentOrigin::get(), "Subqueries in lambda or higher-order function are disabled");
}
} // namespace cspark::catalyst
