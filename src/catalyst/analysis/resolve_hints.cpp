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
#include "cspark/catalyst/analysis/resolve_hints.hpp"
#include "cspark/catalyst/plans/logical/view.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/common/identifier.hpp>
namespace cspark::catalyst {
namespace {
using Plan = LogicalPlan::Ptr;
using Expressions = Expression::Children;
using Names = std::set<std::vector<std::string>>;
std::string upper_hint_name(std::string name) {
    // All registered hint names are ASCII; avoid process-locale case mapping.
    for (auto &c : name) {
        if (static_cast<unsigned char>(c) >= 128)
            throw UnsupportedAnalysisPath("non-ASCII hint name requires Unicode ROOT case mapping");
        if (c >= 'a' && c <= 'z') c = static_cast<char>(c - 'a' + 'A');
    }
    return name;
}
std::optional<HintInfo> strategy_hint(const std::string &name) {
    const auto upper = upper_hint_name(name);
    for (const auto strategy : JoinStrategyHint::strategies())
        if (strategy.hint_aliases().count(upper)) return HintInfo{strategy};
    return {};
}
bool unresolved_hint_pattern(const TreePatternBits &bits) {
    return bits.contains_pattern(TreePattern::UNRESOLVED_HINT);
}
const Literal *string_literal(const Expression::Ptr &expression) {
    const auto *literal = dynamic_cast<const Literal *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    return literal && !literal->value().IsNull() && literal->data_type().id() == duckdb::LogicalTypeId::VARCHAR ? literal : nullptr;
}
bool matches(const std::vector<std::string> &hint, const std::vector<std::string> &query,
             const decltype(ResolveHintsSettings::resolver) &resolver) {
    if (hint.size() > query.size()) return false;
    for (size_t i = 0; i < hint.size(); ++i) {
        const auto &part = query[query.size() - hint.size() + i];
        if (resolver ? !resolver(hint[i], part) : duckdb::Identifier(hint[i]) != duckdb::Identifier(part)) return false;
    }
    return true;
}
Plan apply_join_hint(const Plan &plan, const Names &names, Names &matched,
                     const HintInfo &info, const HintErrorHandler &handler, const decltype(ResolveHintsSettings::resolver) &resolver) {
    const auto *existing = dynamic_cast<const ResolvedHint *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    const auto target = existing ? existing->child() : plan;
    const auto *relation = dynamic_cast<const UnresolvedRelation *>([&] { const auto planning_checked_borrow = target; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    const auto *alias = dynamic_cast<const SubqueryAlias *>([&] { const auto planning_checked_borrow = target; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    std::vector<std::string> identifier;
    if (relation) identifier = relation->multipart_identifier();
    else if (alias) { identifier = alias->identifier().qualifier; identifier.push_back(alias->identifier().name); }
    Plan next = plan;
    bool matched_identifier = false;
    if (relation || alias) {
        // Source Set.find records one matching identifier for each visited node.
        for (const auto &name : names) if (matches(name, identifier, resolver)) {
            matched.insert(name);
            matched_identifier = true;
            next = CurrentOrigin::with_origin(plan->origin(), [&]() -> Plan {
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolvedHint>::make(access, target, existing ? info.merge(existing->hints(), handler) : info); }();
            });
            break;
        }
    }
    // Preserve source fastEquals + recurse, including an equal merged hint.
    const bool recurse = matched_identifier || !(existing || alias || dynamic_cast<const View *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const UnresolvedWith *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()));
    if (plan->fast_equals(*next) && recurse)
        return next->map_children([&](const Plan &child) { return apply_join_hint(child, names, matched, info, handler, resolver); });
    return next;
}
std::pair<std::optional<int32_t>, Expressions> partition_arguments(const Expressions &parameters) {
    if (!parameters.empty()) {
        if (const auto *literal = dynamic_cast<const Literal *>([&] { const auto value = parameters.front(); return value ? &*value : nullptr; }()); literal && !literal->value().IsNull()) {
            const auto &value = literal->value();
            std::optional<int32_t> number;
            switch (value.type().id()) {
            case duckdb::LogicalTypeId::TINYINT: number = value.GetValue<int8_t>(); break;
            case duckdb::LogicalTypeId::SMALLINT: number = value.GetValue<int16_t>(); break;
            case duckdb::LogicalTypeId::INTEGER: number = value.GetValue<int32_t>(); break;
            default: break;
            }
            if (number) return {number, Expressions(parameters.begin() + 1, parameters.end())};
        }
    }
    return {{}, parameters};
}
void validate_parameters(const std::string &name, const Expressions &expressions) {
    Expressions invalid;
    for (const auto &e : expressions) if (!dynamic_cast<const UnresolvedAttribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) invalid.push_back(e);
    if (!invalid.empty()) throw QueryCompilationErrors::invalid_hint_parameter_error(upper_hint_name(name), invalid);
}
} // namespace
LogicalPlan::Ptr ResolveHints::ResolveJoinStrategyHints::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveJoinStrategyHints plan");
    return plan->resolve_operators_up_with_pruning(unresolved_hint_pattern, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *hint = dynamic_cast<const UnresolvedHint *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!hint) return {};
        const auto info = strategy_hint(hint->name());
        if (!info) return {};
        if (hint->parameters().empty()) return [&] { auto access = CurrentAccess::get(); return NodeFactory<ResolvedHint>::make(access, hint->child(), *info); }();
        Names names, matched;
        for (const auto &parameter : hint->parameters()) {
            if (const auto *literal = string_literal(parameter)) names.insert(UnresolvedAttribute::parse_attribute_name(literal->value().GetValue<std::string>()));
            else if (const auto *attribute = dynamic_cast<const UnresolvedAttribute *>([&] { const auto planning_checked_borrow = parameter; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) names.insert(attribute->name_parts());
            else throw QueryCompilationErrors::join_strategy_hint_parameter_not_supported_error(*parameter);
        }
        const auto result = apply_join_hint(hint->child(), names, matched, *info, *handler(), settings().resolver);
        for (const auto &name : matched) names.erase(name);
        std::vector<std::any> parameters;
        for (const auto &parameter : hint->parameters()) parameters.emplace_back(parameter);
        handler()->hint_relations_not_found(hint->name(), parameters, names);
        return result;
    });
}
LogicalPlan::Ptr ResolveHints::ResolveCoalesceHints::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveCoalesceHints plan");
    return plan->resolve_operators_down_with_pruning(unresolved_hint_pattern, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *hint = dynamic_cast<const UnresolvedHint *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        if (!hint) return {};
        const auto name = upper_hint_name(hint->name());
        if (name != "COALESCE" && name != "REPARTITION" && name != "REPARTITION_BY_RANGE" &&
            !(name == "REBALANCE" && settings().adaptive_execution_enabled)) return {};
        // transformStringToAttribute precedes every recognized partition hint.
        const auto original_parameters = hint->parameters();
        Expressions parameters(original_parameters.begin(), original_parameters.end());
        for (auto &parameter : parameters) if (const auto *literal = string_literal(parameter)) {
            if (!settings().parse_multipart_identifier)
                throw UnsupportedAnalysisPath("partition hint string requires SQL multipart identifier parser");
            CurrentOrigin::with_origin(hint->origin(), [&] {
                parameter = [&] { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedAttribute>::make(access, settings().parse_multipart_identifier(literal->value().GetValue<std::string>())); }();
            });
        }
        const auto arguments = partition_arguments(parameters);
        const auto &count = arguments.first;
        const auto &expressions = arguments.second;
        if ((name == "COALESCE" || name == "REPARTITION") && count && expressions.empty())
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Repartition>::make(access, *count, name == "REPARTITION", hint->child()); }();
        if (name == "COALESCE") throw QueryCompilationErrors::invalid_coalesce_hint_parameter_error(name);
        if (name == "REPARTITION") {
            Expressions sorts;
            for (const auto &e : expressions) if (dynamic_cast<const SortOrder *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) sorts.push_back(e);
            if (!sorts.empty()) throw QueryCompilationErrors::invalid_repartition_expressions_error(sorts);
        }
        validate_parameters(hint->name(), expressions);
        if (name == "REBALANCE") return [&] { auto access = CurrentAccess::get(); return NodeFactory<RebalancePartitions>::make(access, expressions, hint->child(), count, std::nullopt, settings().partition_expression_options); }();
        auto partition_expressions = expressions;
        if (name == "REPARTITION_BY_RANGE") for (auto &e : partition_expressions) e = [&] { auto access = CurrentAccess::get(); return NodeFactory<SortOrder>::make(access, e, SortDirection::ascending()); }();
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<RepartitionByExpression>::make(access, partition_expressions, hint->child(), count, std::nullopt, settings().partition_expression_options); }();
    });
}
LogicalPlan::Ptr ResolveHints::RemoveAllHints::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null RemoveAllHints plan");
    return plan->resolve_operators_up_with_pruning(unresolved_hint_pattern, unknown_rule_id,
        [&](const Ptr &node) -> std::optional<Ptr> {
            if (const auto *hint = dynamic_cast<const UnresolvedHint *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                handler()->hint_not_recognized(hint->name(), [&] { const auto view = hint->parameters(); return Expressions(view.begin(), view.end()); }());
                return hint->child();
            }
            return {};
        });
}
LogicalPlan::Ptr ResolveHints::DisableHints::apply(const Ptr &plan) const {
    return fields_.get<0>() ? RemoveAllHints::apply(plan) : plan;
}
} // namespace cspark::catalyst
