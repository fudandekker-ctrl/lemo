#include <duckdb/main/connection.hpp>
#include <duckdb/function/aggregate/distributive_functions.hpp>
#include <core_functions/aggregate/distributive_functions.hpp>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/aggregate/distributive_function_utils.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <type_traits>
#include <algorithm>
#include <limits>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"

namespace lemo {
namespace d = duckdb;
namespace c = catalyst;
namespace {
bool distinct_integer(const c::Expression::Ptr &value) {
    return value && !value->type_annotations() && !value->data_type().HasAlias() &&
        (value->data_type() == d::LogicalType::INTEGER || value->data_type() == d::LogicalType::BIGINT);
}
c::PlanningBorrow<const c::AggregateExpression> count_result(c::Expression::Ptr value) {
    auto access = c::CurrentAccess::get();
    while (const auto alias = access.cast<const c::Alias>(value)) value = alias->child();
    const auto call = access.cast<const c::AggregateExpression>(value);
    if (!call || call->mode() != c::AggregateMode::Complete ||
            native_count_role(*call->aggregate_function()) != NativeCountRole::Arguments ||
            call->aggregate_function()->children().size() != 1) return {};
    const auto arg = access.cast<const c::AttributeReference>(call->aggregate_function()->children()[0]);
    return arg && distinct_integer(arg) ? call : c::PlanningBorrow<const c::AggregateExpression>{};
}
bool integer_literal(const c::Expression::Ptr &value, int32_t expected) {
    const auto literal = c::CurrentAccess::get().cast<const c::Literal>(value);
    return literal && literal->data_type() == d::LogicalType::INTEGER && !literal->value().IsNull() &&
        literal->value().GetValue<int32_t>() == expected;
}
}
namespace {
bool distinct_count_results(const c::Aggregate::AggregateList &results) {
    if (results.size() < 2) return false;
    std::vector<c::Expression::Ptr> arguments;
    for (const auto &result : results) {
        const auto call = count_result(result);
        if (!call || !call->is_distinct() || call->filter()) return false;
        const auto arg = call->aggregate_function()->children()[0];
        for (const auto &previous : arguments) if (previous->semantic_equals(*arg)) return false;
        arguments.push_back(arg);
    }
    return true;
}
}
bool native_distinct_key_attributes(const c::LogicalPlan::Attributes &keys) {
    auto access = c::CurrentAccess::get();
    return !keys.empty() && std::all_of(keys.begin(),keys.end(),[&](const auto &key) {
        return access.cast<const c::AttributeReference>(key) && distinct_integer(key);
    });
}
bool native_key_only_aggregate_input(const c::Aggregate &node) {
    auto access = c::CurrentAccess::get();
    c::LogicalPlan::Attributes groups;
    for (const auto &group : node.grouping_expressions()) {
        const auto attribute = access.cast<const c::AttributeReference>(group);
        if (!attribute) return false;
        groups.push_back(attribute);
    }
    if (!native_distinct_key_attributes(groups)) return false;
    c::AttributeSet keys;
    for (const auto &group : groups) keys = keys.added(group);
    for (const auto &result : node.aggregate_expressions())
        if (!result || !result->deterministic() || c::AggregateExpression::contains_aggregate(*result) ||
                !result->references().subset_of(keys)) return false;
    return true;
}
bool native_ordinary_count_aggregate_input(const c::Aggregate &node) {
    auto access = c::CurrentAccess::get();
    const auto groups = node.grouping_expressions();
    for (const auto &group : groups)
        if (!access.cast<const c::AttributeReference>(group) || !distinct_integer(group)) return false;
    bool has_count = false;
    for (const auto &result : node.aggregate_expressions()) {
        c::Expression::Ptr value = result;
        while (const auto alias = access.cast<const c::Alias>(value)) value = alias->child();
        if (const auto attribute = access.cast<const c::AttributeReference>(value)) {
            if (std::none_of(groups.begin(),groups.end(),[&](const auto &group) {
                    return group->fast_equals(*attribute);
                })) return false;
            continue;
        }
        const auto call = access.cast<const c::AggregateExpression>(value);
        if (!call || call->mode()!=c::AggregateMode::Complete || call->is_distinct() || call->filter() ||
                native_count_role(*call->aggregate_function())==NativeCountRole::None) return false;
        has_count = true;
    }
    return has_count;
}
bool native_multi_count_distinct_input(const c::Aggregate &node) {
    const auto groups = node.grouping_expressions().size();
    if (node.aggregate_expressions().size() < groups + 2) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!c::CurrentAccess::get().cast<const c::AttributeReference>(node.grouping_expressions()[i]) ||
                !distinct_integer(node.grouping_expressions()[i]) ||
                !node.aggregate_expressions()[i]->fast_equals(*node.grouping_expressions()[i])) return false;
    const auto results = node.aggregate_expressions();
    return distinct_count_results(c::Aggregate::AggregateList(results.begin()+groups,results.end()));
}
bool native_multi_count_distinct_expansion(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    const size_t distincts = rows.size();
    if (distincts < 2 || distincts > size_t(std::numeric_limits<int32_t>::max()) || output.size() < distincts + 1) return false;
    const size_t groups = output.size() - distincts - 1, gid = output.size() - 1;
    if (!output[gid] ||
            output[gid]->data_type() != d::LogicalType::INTEGER || output[gid]->nullable() ||
            output[gid]->type_annotations() || output[gid]->data_type().HasAlias()) return false;
    for (size_t i = 0; i < groups; ++i) if (!distinct_integer(output[i])) return false;
    for (size_t i = groups; i < gid; ++i) if (!distinct_integer(output[i]) || !output[i]->nullable()) return false;
    auto access = c::CurrentAccess::get();
    const auto actual_input = [&](const auto &arg) {
        return std::any_of(input.begin(),input.end(),[&](const auto &field) {
            return distinct_integer(field) && field->expr_id() == arg->expr_id() &&
                field->data_type().EqualsIncludingCollation(arg->data_type()) && (!field->nullable() || arg->nullable());
        });
    };
    std::vector<c::Expression::Ptr> active;
    for (size_t row = 0; row < distincts; ++row) {
        if (rows[row].size() != output.size() || !integer_literal(rows[row][gid], int32_t(row+1))) return false;
        for (size_t i = 0; i < groups; ++i) {
            const auto key = access.cast<const c::AttributeReference>(rows[row][i]);
            if (!key || !distinct_integer(key) || !actual_input(key) || !key->fast_equals(*output[i])) return false;
        }
        for (size_t column = 0; column < distincts; ++column) {
            if (column == row) continue;
            const auto nil = access.cast<const c::Literal>(rows[row][groups+column]);
            if (!nil || !nil->value().IsNull() || !nil->data_type().EqualsIncludingCollation(output[groups+column]->data_type())) return false;
        }
        const auto arg = access.cast<const c::AttributeReference>(rows[row][groups+row]);
        if (!arg || !distinct_integer(arg) || !arg->data_type().EqualsIncludingCollation(output[groups+row]->data_type()) || !actual_input(arg)) return false;
        for (const auto &previous : active) if (previous->semantic_equals(*arg)) return false;
        active.push_back(arg);
    }
    for (size_t i = 0; i < output.size(); ++i)
        for (size_t j = 0; j < i; ++j)
            if (output[i]->expr_id() == output[j]->expr_id()) return false;
    return true;
}
bool native_multi_count_distinct_rewrite(const c::Aggregate &outer) {
    auto access = c::CurrentAccess::get();
    const auto groups = outer.grouping_expressions().size();
    if (outer.aggregate_expressions().size() < groups + 2) return false;
    const auto inner = access.cast<const c::Aggregate>(outer.child());
    const auto expand = inner ? access.cast<const c::Expand>(inner->child()) : c::PlanningBorrow<const c::Expand>{};
    const size_t width = outer.aggregate_expressions().size() + 1;
    if (!expand || !native_multi_count_distinct_expansion(expand->projections(),expand->output(),expand->child()->output()) ||
            expand->output().size() != width || inner->grouping_expressions().size() != width || inner->aggregate_expressions().size() != width) return false;
    const auto keys = expand->output();
    for (size_t i = 0; i < keys.size(); ++i)
        if (!inner->grouping_expressions()[i]->semantic_equals(*keys[i]) ||
                !inner->aggregate_expressions()[i]->fast_equals(*keys[i])) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!outer.grouping_expressions()[i]->fast_equals(*keys[i]) ||
                !outer.aggregate_expressions()[i]->fast_equals(*keys[i])) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> calls;
    for (size_t i = groups; i < outer.aggregate_expressions().size(); ++i) {
        const auto call = count_result(outer.aggregate_expressions()[i]);
        if (!call) return false;
        calls.push_back(call);
    }
    return native_multi_count_distinct_filters(calls,keys);
}
bool native_multi_count_distinct_filters(const std::vector<c::PlanningBorrow<const c::AggregateExpression>> &calls,
        const c::LogicalPlan::Attributes &keys) {
    const size_t distincts = calls.size();
    if (distincts < 2 || distincts > size_t(std::numeric_limits<int32_t>::max()) || keys.size() < distincts + 1) return false;
    const size_t groups = keys.size() - distincts - 1, gid = keys.size() - 1;
    if (!keys[gid] ||
            keys[gid]->data_type() != d::LogicalType::INTEGER || keys[gid]->nullable() ||
            keys[gid]->type_annotations() || keys[gid]->data_type().HasAlias()) return false;
    for (size_t i = 0; i < gid; ++i) if (!distinct_integer(keys[i])) return false;
    auto access = c::CurrentAccess::get();
    std::vector<bool> seen(distincts,false);
    for (const auto &call : calls) {
        if (!call || call->is_distinct() || !call->filter() ||
                (call->mode() != c::AggregateMode::Complete && call->mode() != c::AggregateMode::Partial) ||
                native_count_role(*call->aggregate_function()) != NativeCountRole::Arguments ||
                call->aggregate_function()->children().size() != 1) return false;
        const auto equal = access.cast<const c::EqualTo>(*call->filter());
        const auto arg = access.cast<const c::AttributeReference>(call->aggregate_function()->children()[0]);
        if (!equal || !equal->binding_matches_input() || !arg || !distinct_integer(arg)) return false;
        size_t index = 0;
        while (index < distincts && !arg->semantic_equals(*keys[groups+index])) ++index;
        if (index == distincts || seen[index] ||
                !((equal->left()->semantic_equals(*keys[gid]) && integer_literal(equal->right(),int32_t(index+1))) ||
                  (equal->right()->semantic_equals(*keys[gid]) && integer_literal(equal->left(),int32_t(index+1))))) return false;
        seen[index] = true;
    }
    return std::all_of(seen.begin(),seen.end(),[](bool value) { return value; });
}

bool native_mixed_multi_count_distinct_input(const c::Aggregate &node) {
    const auto groups = node.grouping_expressions().size();
    if (node.aggregate_expressions().size() < groups + 3) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!c::CurrentAccess::get().cast<const c::AttributeReference>(node.grouping_expressions()[i]) ||
                !distinct_integer(node.grouping_expressions()[i]) ||
                !node.aggregate_expressions()[i]->fast_equals(*node.grouping_expressions()[i])) return false;
    c::Aggregate::AggregateList distinct;
    size_t regulars = 0;
    for (size_t i = groups; i < node.aggregate_expressions().size(); ++i) {
        const auto named = node.aggregate_expressions()[i];
        c::Expression::Ptr result = named;
        while (const auto alias = c::CurrentAccess::get().cast<const c::Alias>(result)) result = alias->child();
        const auto call = c::CurrentAccess::get().cast<const c::AggregateExpression>(result);
        if (!call || call->mode() != c::AggregateMode::Complete || call->filter()) return false;
        if (call->is_distinct()) distinct.push_back(named);
        else if (native_count_role(*call->aggregate_function()) == NativeCountRole::Star || count_result(call)) ++regulars;
        else return false;
    }
    return regulars >= 1 && distinct_count_results(distinct);
}
std::optional<size_t> native_mixed_multi_count_distinct_keys(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    if (rows.size() < 3) return {};
    const size_t distincts = rows.size() - 1;
    for (const auto &row : rows) if (row.size() != output.size()) return {};
    auto access = c::CurrentAccess::get();
    for (size_t groups = 0; groups + distincts < output.size(); ++groups) {
        const size_t keys = groups + distincts + 1;
        if (output.size() < keys || !integer_literal(rows[0][keys-1],0)) continue;
        bool valid = true;
        for (size_t i = 0; i < groups; ++i)
            valid &= rows[0][i] && output[i] && rows[0][i]->fast_equals(*output[i]);
        if (!valid) continue;
        for (size_t i = groups; i < groups + distincts; ++i) {
            const auto nil = access.cast<const c::Literal>(rows[0][i]);
            valid &= nil && nil->value().IsNull() && output[i] && nil->data_type().EqualsIncludingCollation(output[i]->data_type());
        }
        c::Expand::Projections distinct_rows;
        for (size_t row = 1; row < rows.size(); ++row) distinct_rows.emplace_back(rows[row].begin(),rows[row].begin()+keys);
        const c::LogicalPlan::Attributes key_output(output.begin(),output.begin()+keys);
        if (!valid || !native_multi_count_distinct_expansion(distinct_rows,key_output,input)) continue;
        for (size_t column = keys; column < output.size(); ++column) {
            const auto arg = access.cast<const c::AttributeReference>(rows[0][column]);
            if (!arg || !distinct_integer(arg) || !distinct_integer(output[column]) || !output[column]->nullable() ||
                    !arg->data_type().EqualsIncludingCollation(output[column]->data_type()) ||
                    std::none_of(input.begin(),input.end(),[&](const auto &field) {
                        return distinct_integer(field) && field->expr_id() == arg->expr_id() &&
                            field->data_type().EqualsIncludingCollation(arg->data_type()) && (!field->nullable() || arg->nullable());
                    })) { valid = false; break; }
            for (size_t i = 0; i < column; ++i) valid &= output[i]->expr_id() != output[column]->expr_id();
            for (size_t row = 1; row < rows.size(); ++row) {
                const auto nil = access.cast<const c::Literal>(rows[row][column]);
                valid &= nil && nil->value().IsNull() && nil->data_type().EqualsIncludingCollation(output[column]->data_type());
            }
        }
        if (valid) return keys;
    }
    return {};
}
bool native_mixed_multi_count_distinct_expansion(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    return native_mixed_multi_count_distinct_keys(rows,output,input).has_value();
}
bool native_mixed_multi_count_distinct_regular(const c::AggregateExpression &call, const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    const auto keys = native_mixed_multi_count_distinct_keys(rows,output,input);
    if (!keys || call.is_distinct() || call.filter()) return false;
    const auto function = call.aggregate_function();
    if (native_count_role(*function) == NativeCountRole::Star) return true;
    const auto args = function->children();
    return native_count_role(*function) == NativeCountRole::Arguments && args.size() == 1 &&
        std::any_of(output.begin()+*keys,output.end(),[&](const auto &column) { return args[0]->fast_equals(*column); });
}
bool native_mixed_multi_count_distinct_filters(d::Connection &connection,
        const std::vector<c::PlanningBorrow<const c::AggregateExpression>> &calls, const c::LogicalPlan::Attributes &input, size_t groups) {
    if (groups > input.size() || calls.size() < 3) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> counts, firsts;
    for (const auto &call : calls) {
        if (!call || call->is_distinct() || !call->filter() ||
                (call->mode() != c::AggregateMode::Complete && call->mode() != c::AggregateMode::Partial)) return false;
        (native_count_role(*call->aggregate_function()) == NativeCountRole::Arguments ? counts : firsts).push_back(call);
    }
    if (counts.size() < 2 || firsts.empty() || counts.size() > input.size() - groups ||
            input.size() - groups - counts.size() <= 1) return false;
    const size_t gid = groups + counts.size(), regular = gid + 1;
    for (size_t i = regular; i < input.size(); ++i)
        if (!input[i] || input[i]->data_type() != d::LogicalType::BIGINT || input[i]->type_annotations() || input[i]->data_type().HasAlias()) return false;
    for (const auto &call : firsts) {
        const auto function = call->aggregate_function();
        const auto first = native_first_ignore_nulls(connection,*function);
        const auto equal = c::CurrentAccess::get().cast<const c::EqualTo>(*call->filter());
        if (!first || !*first || function->children().size() != 1 ||
                std::none_of(input.begin()+regular,input.end(),[&](const auto &column) { return function->children()[0]->fast_equals(*column); }) || !equal || !equal->binding_matches_input() ||
                !((equal->left()->semantic_equals(*input[gid]) && integer_literal(equal->right(),0)) ||
                  (equal->right()->semantic_equals(*input[gid]) && integer_literal(equal->left(),0)))) return false;
    }
    const c::LogicalPlan::Attributes keys(input.begin(),input.begin()+regular);
    return native_multi_count_distinct_filters(counts,keys);
}
bool native_mixed_multi_count_distinct_inner(const c::Aggregate &inner) {
    auto access = c::CurrentAccess::get();
    const auto expand = access.cast<const c::Expand>(inner.child());
    const auto keys = expand ? native_mixed_multi_count_distinct_keys(expand->projections(),expand->output(),expand->child()->output()) : std::optional<size_t>{};
    if (!keys || inner.grouping_expressions().size() != *keys || inner.aggregate_expressions().size() <= *keys) return false;
    for (size_t i = 0; i < *keys; ++i)
        if (!inner.grouping_expressions()[i]->fast_equals(*expand->output()[i]) ||
                !inner.aggregate_expressions()[i]->fast_equals(*expand->output()[i])) return false;
    for (size_t i = *keys; i < inner.aggregate_expressions().size(); ++i) {
        c::Expression::Ptr regular = inner.aggregate_expressions()[i];
        while (const auto alias = access.cast<const c::Alias>(regular)) regular = alias->child();
        const auto call = access.cast<const c::AggregateExpression>(regular);
        if (!call || call->mode() != c::AggregateMode::Complete ||
                !native_mixed_multi_count_distinct_regular(*call,expand->projections(),expand->output(),expand->child()->output())) return false;
    }
    return true;
}
bool native_mixed_multi_count_distinct_rewrite(d::Connection &connection, const c::Aggregate &outer) {
    auto access = c::CurrentAccess::get();
    const auto groups = outer.grouping_expressions().size();
    if (outer.aggregate_expressions().size() < groups + 3) return false;
    const auto inner = access.cast<const c::Aggregate>(outer.child());
    if (!inner || !native_mixed_multi_count_distinct_inner(*inner) || inner->output().size() < groups + 4) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!outer.grouping_expressions()[i]->fast_equals(*inner->output()[i]) ||
                !outer.aggregate_expressions()[i]->fast_equals(*inner->output()[i])) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> calls;
    size_t defaults = 0;
    for (size_t i = groups; i < outer.aggregate_expressions().size(); ++i) {
        c::Expression::Ptr result = outer.aggregate_expressions()[i];
        while (const auto alias = access.cast<const c::Alias>(result)) result = alias->child();
        if (const auto coalesce = access.cast<const c::Coalesce>(result)) {
            const auto children = coalesce->children();
            const auto zero = children.size() == 2 ? access.cast<const c::Literal>(children[1]) : c::PlanningBorrow<const c::Literal>{};
            if (!zero || zero->data_type() != d::LogicalType::BIGINT || zero->value().IsNull() || zero->value().GetValue<int64_t>() != 0) return false;
            result = children[0]; ++defaults;
            const auto call = access.cast<const c::AggregateExpression>(result);
            if (!call || native_first_ignore_nulls(connection,*call->aggregate_function()) != std::optional<bool>(true)) return false;
        }
        const auto call = access.cast<const c::AggregateExpression>(result);
        if (!call) return false;
        calls.push_back(call);
    }
    const auto distincts = std::count_if(calls.begin(),calls.end(),[](const auto &call) {
        return native_count_role(*call->aggregate_function()) == NativeCountRole::Arguments;
    });
    return defaults == calls.size() - size_t(distincts) && defaults >= 1 &&
        native_mixed_multi_count_distinct_filters(connection,calls,inner->output(),groups);
}

} // namespace lemo
