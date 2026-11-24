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
#include "cspark/catalyst/analysis/extract_window_expressions.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "cspark/catalyst/expressions/named_argument_expression.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <unordered_map>
namespace cspark::catalyst {
namespace {
using Named = LogicalPlan::Named;
using NamedExpressions = std::vector<Named>;
bool has_window(const Expression::Ptr &expression) { return WindowExpression::has_window_expression(*expression); }
bool has_window(const NamedExpressions &expressions) {
    return std::any_of(expressions.begin(), expressions.end(), [](const auto &e) { return has_window(e); });
}
Named named(const Expression::Ptr &expression) {
    auto result = CurrentAccess::get().cast<const NamedExpression>(expression);
    if (!result) throw std::logic_error("window extraction lost named expression");
    return result;
}
bool expressions_equal(const Expression::Children &a, const Expression::Children &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) if (!a[i]->fast_equals(*b[i])) return false;
    return true;
}
// Scala LinkedHashMap: canonicalized structural keys, stable insertion order,
// replacing an existing key retains its original position.
class ExtractedExpressions {
public:
    NamedExpressions values;
    Expression::Ptr get_or_extract(const Expression::Ptr &key, const Expression::Ptr &value) {
        const auto canonical = key->canonicalized();
        auto found = indices_.find(canonical);
        if (found == indices_.end()) {
            auto alias = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, value, "_w" + std::to_string(values.size())); }();
            found = indices_.emplace(canonical, values.size()).first; values.push_back(alias);
        }
        return values[found->second]->to_attribute();
    }
    void put(const Expression::Ptr &key, Named value) {
        auto [found, inserted] = indices_.emplace(key->canonicalized(), values.size());
        if (inserted) values.push_back(std::move(value)); else values[found->second] = std::move(value);
    }
private:
    std::unordered_map<Expression::Ptr, size_t, ExpressionHash, StructuralExpressionEquals> indices_;
};
PlanningBorrow<const SortOrder> extract_order(const PlanningBorrow<const SortOrder> &order,
                            const std::function<Expression::Ptr(const Expression::Ptr &)> &extract) {
    const auto children_view = order->children(); Expression::Children children(children_view.begin(), children_view.end()); children[0] = extract(order->child());
    return CurrentAccess::get().cast<const SortOrder>(order->with_new_children(std::move(children)));
}
}
std::pair<ExtractWindowExpressions::NamedExpressions, ExtractWindowExpressions::NamedExpressions>
ExtractWindowExpressions::extract(const NamedExpressions &expressions) {
    NamedExpressions windows, regular;
    for (const auto &expression : expressions) (has_window(expression) ? windows : regular).push_back(expression);
    ExtractedExpressions extracted;
    std::function<Expression::Ptr(const Expression::Ptr &)> extract_expression;
    extract_expression = [&](const Expression::Ptr &expression) -> Expression::Ptr {
        if (const auto ne = CurrentAccess::get().cast<const NamedExpression>(expression)) {
            auto missing = AttributeSet::from_expressions({expression});
            for (const auto &item : regular) missing = missing.removed(item->to_attribute());
            for (const auto &item : extracted.values) missing = missing.removed(item->to_attribute());
            if (!missing.empty()) extracted.put(ne, ne);
            return ne;
        }
        if (expression->foldable()) return expression;
        if (const auto order = CurrentAccess::get().cast<const SortOrder>(expression)) return extract_order(order, extract_expression);
        if (const auto argument = CurrentAccess::get().cast<const NamedArgumentExpression>(expression)) {
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<NamedArgumentExpression>::make(access, argument->key(), extracted.get_or_extract(argument, argument->value())); }();
        }
        return extracted.get_or_extract(expression, expression);
    };
    Expression::Children seen_window_aggregates;
    for (auto &expression : windows) {
        expression = named(expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (CurrentAccess::get().cast<const WindowFunction>(node)) {
                const auto children_view = node->children(); Expression::Children children(children_view.begin(), children_view.end()); for (auto &child : children) child = extract_expression(child);
                return node->with_new_children(std::move(children));
            }
            if (const auto spec = CurrentAccess::get().cast<const WindowSpecDefinition>(node)) {
                auto partitions = spec->partition_spec().to_vector(); for (auto &partition : partitions) partition = extract_expression(partition);
                auto orders = spec->order_spec().to_vector(); for (auto &order : orders) order = extract_order(order, extract_expression);
                return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowSpecDefinition>::make(access, partitions, orders, spec->frame_specification(), spec->native_binding()); }();
            }
            if (const auto window = CurrentAccess::get().cast<const WindowExpression>(node)) {
                if (const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(window->window_function())) {
                    if (aggregate->filter()) throw QueryCompilationErrors::window_aggregate_function_with_filter_not_supported_error();
                    const auto arguments_view = aggregate->aggregate_function()->children();
                    Expression::Children arguments(arguments_view.begin(), arguments_view.end());
                    for (auto &argument : arguments) argument = extract_expression(argument);
                    const auto children_view = aggregate->children(); Expression::Children children(children_view.begin(), children_view.end()); children[0] = aggregate->aggregate_function()->with_new_children(arguments);
                    auto rewritten = aggregate->with_new_children(children);
                    seen_window_aggregates.push_back(rewritten);
                    return [&] { auto access = CurrentAccess::get(); return NodeFactory<WindowExpression>::make(access, rewritten, window->window_spec()); }();
                }
            }
            if (const auto aggregate = CurrentAccess::get().cast<const AggregateExpression>(node)) {
                for (const auto &child : aggregate->aggregate_function()->children()) {
                    if (has_window(child)) throw QueryCompilationErrors::window_function_inside_aggregate_function_not_allowed_error();
                }
                if (std::none_of(seen_window_aggregates.begin(), seen_window_aggregates.end(),
                    [&](const auto &seen) { return seen->fast_equals(*aggregate); })) return extracted.get_or_extract(aggregate, aggregate);
            }
            if (CurrentAccess::get().cast<const Attribute>(node)) return extract_expression(node);
            return {};
        }));
    }
    regular.insert(regular.end(), extracted.values.begin(), extracted.values.end());
    return {windows, regular};
}
LogicalPlan::Ptr ExtractWindowExpressions::add_window(const NamedExpressions &expressions, const Ptr &child) {
    NamedExpressions extracted, projected;
    for (const auto &expression : expressions) {
        projected.push_back(named(expression->transform_down([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (const auto alias = CurrentAccess::get().cast<const Alias>(node)) {
                if (CurrentAccess::get().cast<const WindowExpression>(alias->child())) { extracted.push_back(alias); return alias->to_attribute(); }
            }
            if (CurrentAccess::get().cast<const WindowExpression>(node)) {
                auto alias = [&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, node, "_we" + std::to_string(extracted.size())); }();
                extracted.push_back(alias); return alias->to_attribute();
            }
            return {};
        })));
    }
    struct Group { Expression::Children partitions; SortOrder::Ordering orders; WindowFunctionType type; NamedExpressions expressions; };
    struct Key {
        Expression::Children partitions;
        SortOrder::Ordering orders;
        WindowFunctionType type;
        bool operator==(const Key &other) const {
            return type == other.type && expressions_equal(partitions, other.partitions) &&
                expressions_equal(Expression::Children(orders.begin(), orders.end()), Expression::Children(other.orders.begin(), other.orders.end()));
        }
    };
    struct KeyHash {
        size_t operator()(const Key &key) const {
            size_t hash = static_cast<size_t>(key.type);
            for (const auto &expression : key.partitions) hash ^= expression->hash_code() + (hash << 6) + (hash >> 2);
            hash ^= key.partitions.size();
            for (const auto &order : key.orders) hash ^= order->hash_code() + (hash << 6) + (hash >> 2);
            return hash;
        }
    };
    std::vector<Group> groups;
    std::unordered_map<Key, size_t, KeyHash> indices;
    for (const auto &expression : extracted) {
        std::vector<PlanningBorrow<const WindowSpecDefinition>> specs;
        expression->foreach([&](const Expression::Ptr &node) {
            if (const auto window = CurrentAccess::get().cast<const WindowExpression>(node)) {
                const auto spec = window->window_spec();
                if (std::none_of(specs.begin(), specs.end(), [&](const auto &other) { return other->fast_equals(*spec); })) specs.push_back(spec);
            }
        });
        if (specs.empty()) throw QueryCompilationErrors::expression_without_window_expression_error(*expression);
        if (specs.size() > 1) {
            Expression::Children descriptions(specs.begin(), specs.end());
            throw QueryCompilationErrors::expression_with_multi_window_expressions_error(*expression, descriptions);
        }
        const auto &spec = specs.front(); const auto type = window_function_type(expression);
        auto [found, inserted] = indices.emplace(Key{spec->partition_spec().to_vector(), spec->order_spec().to_vector(), type}, groups.size());
        if (inserted) groups.push_back({spec->partition_spec().to_vector(), spec->order_spec().to_vector(), type, {}});
        groups[found->second].expressions.push_back(expression);
    }
    Ptr windows = child;
    for (const auto &group : groups) windows = [&] { auto access = CurrentAccess::get(); return NodeFactory<Window>::make(access, group.expressions, group.partitions, group.orders, windows); }();
    const auto output = windows->output(); NamedExpressions result(output.begin(), output.end());
    result.insert(result.end(), projected.begin(), projected.end());
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, result, windows); }();
}
LogicalPlan::Ptr ExtractWindowExpressions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null window extraction plan");
    return plan->resolve_operators_down_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::WINDOW_EXPRESSION); },
        rule_id(), [](const Ptr &node) -> std::optional<Ptr> {
            if (const auto filter = CurrentAccess::get().cast<const Filter>(node); filter && has_window(filter->condition()))
                throw QueryCompilationErrors::window_function_not_allowed_error("WHERE");
            const auto having = CurrentAccess::get().cast<const UnresolvedHaving>(node);
            if (having && has_window(having->having_condition())) throw QueryCompilationErrors::window_function_not_allowed_error("HAVING");
            auto aggregate = CurrentAccess::get().cast<const Aggregate>(having ? having->child() : node);
            if (having && aggregate && aggregate->child()->resolved() && has_window(aggregate->aggregate_expressions()) &&
                [&] { const auto planning_range_0 = aggregate->expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->resolved(); }); }()) {
                for (const auto &expression : aggregate->aggregate_expressions()) {
                    expression->foreach([](const Expression::Ptr &e) {
                        if (const auto lca = CurrentAccess::get().cast<const LateralColumnAliasReference>(e))
                            throw QueryCompilationErrors::lateral_column_alias_in_agg_with_window_and_having_unsupported_error(lca->name_parts());
                    });
                }
                const auto extracted = extract(aggregate->aggregate_expressions());
                const auto &windows = extracted.first;
                const auto &regular = extracted.second;
                auto grouped = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(), regular, aggregate->child()); }();
                auto filtered = [&] { auto access = CurrentAccess::get(); return NodeFactory<Filter>::make(access, having->having_condition(), grouped); }();
                auto with_window = add_window(windows, filtered);
                const auto output = aggregate->output(); return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, NamedExpressions(output.begin(), output.end()), with_window); }();
            }
            if (!node->children_resolved()) return {};
            NamedExpressions original; Ptr child; LogicalPlan::Expressions grouping;
            if (aggregate && !having) { original = aggregate->aggregate_expressions(); child = aggregate->child(); grouping = aggregate->grouping_expressions(); }
            else if (const auto project = CurrentAccess::get().cast<const Project>(node)) { const auto view = project->project_list(); original.assign(view.begin(), view.end()); child = project->child(); }
            else return {};
            if (!has_window(original) || ![&] { const auto planning_range_0 = node->expressions(); return std::all_of(planning_range_0.begin(), planning_range_0.end(), [](const auto &e) { return e->resolved(); }); }() ||
                std::any_of(original.begin(), original.end(), [](const auto &e) { return e->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE); })) return {};
            const auto extracted = extract(original);
            const auto &windows = extracted.first;
            const auto &regular = extracted.second;
            Ptr prepared;
            if (aggregate) prepared = [&] { auto access = CurrentAccess::get(); return NodeFactory<Aggregate>::make(access, grouping, regular, child); }();
            else prepared = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, regular, child); }();
            auto with_window = add_window(windows, prepared);
            NamedExpressions output; for (const auto &expression : original) output.push_back(expression->to_attribute());
            return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, output, with_window); }();
        });
}
} // namespace cspark::catalyst
