#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/normalize_nan_and_zero.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include <map>
#include <limits>
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/ranking_window_functions.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include <algorithm>
#include <stdexcept>
#include <utility>

namespace lemo {
namespace c = catalyst;
namespace {
using LP = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
}
// Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// ExtractWindowExpressions projects WindowSpec inputs and synchronizes
// RankLike's internal ORDER. The ingress already has a bound Window node;
// retain it and its public identities while installing the same value slots.
c::LogicalPlan::Ptr lower_native_window_keys(const LP &plan) {
    require(bool(plan), "native Window key preparation requires its actual bound LP");
    if (!plan->tree_pattern_bits().contains_pattern(c::TreePattern::WINDOW)) return plan;
    auto access = c::CurrentAccess::get();
    return plan->transform_up([&](const LP &node) -> std::optional<LP> {
        auto working = node->transform_expressions_up([&](const Expr &expression) -> std::optional<Expr> {
            const auto query = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(expression);
            if (!query) return {};
            const auto prepared = lower_native_window_keys(query->plan());
            if (prepared == query->plan()) return {};
            auto result = query->with_new_plan(prepared);
            result->copy_tags_from(*query);
            return result;
        });
        const auto unchanged = [&]() -> std::optional<LP> {
            return working == node ? std::nullopt : std::optional<LP>{working};
        };
        const auto window = access.cast<const c::Window>(working);
        if (!window || window->is_streaming() || window->window_expressions().empty()) return unchanged();
        auto partitions = window->partition_spec();
        auto orders = window->order_spec();
        // Preserve the source-normalized partition tuple until physical
        // preparation can retract unsupported inferred candidate pairs. ORDER
        // slots still need preparing here when FoldablePropagation inlines them.
        const auto partition_input = [&](const Expr &key) -> Expr {
            const auto known = access.cast<const c::KnownFloatingPointNormalized>(key);
            const auto normalized = known ? access.cast<const c::NormalizeNaNAndZero>(known->child()) : nullptr;
            if (normalized && normalized->binding_matches_input() &&
                access.cast<const c::AttributeReference>(normalized->child())) return normalized->child();
            return key;
        };
        const auto needs_slot = [&](const Expr &key) {
            return !access.cast<const c::AttributeReference>(key);
        };
        const auto partition_needs_slot = [&](const Expr &key) {
            return needs_slot(key) && partition_input(key) == key;
        };
        bool needed = std::any_of(partitions.begin(), partitions.end(), partition_needs_slot);
        for (const auto &order : orders) needed |= needs_slot(order->child());
        if (!needed) return unchanged();
        const auto eligible = [&](const Expr &key) {
            return !needs_slot(key) || (key->resolved() && key->deterministic() && !key->throwable());
        };
        if (!std::all_of(partitions.begin(), partitions.end(), eligible) ||
                !std::all_of(orders.begin(), orders.end(), [&](const auto &order) { return eligible(order->child()); }))
            return unchanged(); // Do not move observable exceptions ahead of sorting/group consumption.
        c::Project::ProjectList projects;
        for (const auto &attribute : window->child()->output()) projects.push_back(attribute);
        std::vector<std::pair<Expr, c::AttributePtr>> slots;
        const auto materialize = [&](const Expr &key) -> Expr {
            if (!needs_slot(key)) return key;
            const auto found = std::find_if(slots.begin(), slots.end(), [&](const auto &slot) {
                return slot.first->fast_equals(*key);
            });
            if (found != slots.end()) return found->second;
            auto alias = c::NodeFactory<c::Alias>::make(access, key, "__native_window_key");
            projects.push_back(alias);
            auto attribute = alias->to_attribute();
            slots.emplace_back(key, attribute);
            return attribute;
        };
        for (auto &key : partitions) if (partition_needs_slot(key)) key = materialize(key);
        for (auto &order : orders)
            if (needs_slot(order->child())) order = c::NodeFactory<c::SortOrder>::make(access,
                materialize(order->child()), order->direction(), order->null_ordering(),
                order->same_order_expressions(), order->native_binding());
        c::Window::WindowExpressions expressions;
        const auto original_partitions = window->partition_spec();
        const auto original_orders = window->order_spec();
        const auto rewrite_rank = [&](Expr function) {
            if (const auto rank = access.cast<const c::RankLike>(function)) {
                // Empty internal ORDER is the original Analyzer input form.
                // A nonempty bound ORDER must authenticate before replacement.
                const auto original_inputs = function->children();
                if (!original_inputs.empty()) {
                    require(original_inputs.size() == original_orders.size(), "native ranking internal ORDER width differs");
                    for (size_t i = 0; i < original_orders.size(); ++i)
                        require(original_inputs[i]->fast_equals(*original_orders[i]->child()),
                            "native ranking internal ORDER differs from its original Window specification");
                }
                c::Expression::Children inputs;
                for (const auto &order : orders) inputs.push_back(order->child());
                function = access.cast<const c::Expression>(rank->with_order(inputs));
                require(bool(function), "native RankLike key preparation lost its actual expression");
            }
            return function;
        };
        for (const auto &named : window->window_expressions()) {
            const auto alias = access.cast<const c::Alias>(named);
            const auto expression = alias ? access.cast<const c::WindowExpression>(alias->child()) :
                c::PlanningBorrow<const c::WindowExpression>{};
            require(bool(expression), "native Window key preparation requires actual Window aliases");
            const auto original = expression->window_spec();
            require(original->partition_spec().size() == original_partitions.size() &&
                original->order_spec().size() == original_orders.size(), "native Window expression specification differs from its node");
            for (size_t i = 0; i < original_partitions.size(); ++i)
                require(original->partition_spec()[i]->fast_equals(*original_partitions[i]) ||
                    original->partition_spec()[i]->fast_equals(*partition_input(original_partitions[i])),
                    "native Window expression PARTITION differs from its node");
            for (size_t i = 0; i < original_orders.size(); ++i)
                require(original->order_spec()[i]->fast_equals(*original_orders[i]),
                    "native Window expression ORDER differs from its node");
            const auto function = rewrite_rank(expression->window_function());
            auto spec = c::NodeFactory<c::WindowSpecDefinition>::make(access, partitions, orders,
                original->frame_specification(), original->native_binding());
            auto value = c::NodeFactory<c::WindowExpression>::make(access, function, spec);
            expressions.push_back(access.cast<const c::NamedExpression>(alias->with_new_children({value})));
        }
        LP child = window->child();
        if (const auto candidate = access.cast<const c::WindowGroupLimit>(child)) {
            const auto candidate_partitions = candidate->partition_spec();
            const auto candidate_orders = candidate->order_spec();
            require(candidate_partitions.size() == original_partitions.size() && candidate_orders.size() == original_orders.size(),
                "native WindowGroupLimit key specification differs from its Window");
            for (size_t i = 0; i < original_partitions.size(); ++i)
                require(candidate_partitions[i]->fast_equals(*original_partitions[i]) ||
                    candidate_partitions[i]->fast_equals(*partition_input(original_partitions[i])),
                    "native WindowGroupLimit PARTITION differs from its Window");
            for (size_t i = 0; i < original_orders.size(); ++i)
                require(candidate_orders[i]->fast_equals(*original_orders[i]),
                    "native WindowGroupLimit ORDER differs from its Window");
            auto input = c::NodeFactory<c::Project>::make(access, std::move(projects), candidate->child());
            auto bounded_partitions = partitions;
            for (auto &key : bounded_partitions) key = partition_input(key);
            auto bounded = c::NodeFactory<c::WindowGroupLimit>::make(access, bounded_partitions, orders,
                rewrite_rank(candidate->rank_like_function()), candidate->limit(), input);
            bounded->copy_tags_from(*candidate);
            child = bounded;
        } else child = c::NodeFactory<c::Project>::make(access, std::move(projects), child);
        auto prepared = c::NodeFactory<c::Window>::make(access, std::move(expressions), partitions, orders, child, window->hint());
        prepared->copy_tags_from(*window);
        c::Project::ProjectList output;
        for (const auto &attribute : window->output()) output.push_back(attribute);
        auto result = c::NodeFactory<c::Project>::make(access, std::move(output), prepared);
        result->copy_tags_from(*window);
        return result;
    });
}
// Spark's physical RowBoundOrdering consumes evaluated INTEGER literals.
// Keep that required lowering independent of the optional optimizer fold rule.
c::LogicalPlan::Ptr freeze_native_window_frame_constants(duckdb::Connection &connection,const LP &plan) {
    require(bool(plan),"native Window frame preparation requires its actual bound LP");
    if (!plan->tree_pattern_bits().contains_pattern(c::TreePattern::SPECIFIED_WINDOW_FRAME)) return plan;
    auto access=c::CurrentAccess::get();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    std::map<const c::SpecifiedWindowFrame *,c::PlanningBorrow<const c::SpecifiedWindowFrame>> prepared;
    return plan->transform_all_expressions_with_subqueries([&](const Expr &expression)->std::optional<Expr> {
        const auto frame=access.cast<const c::SpecifiedWindowFrame>(expression);
        if(!frame)return {};
        const bool rows=!(frame->frame_type()==c::RangeFrame);
        const auto boundaries=frame->value_boundary();
        if(!rows && std::any_of(boundaries.begin(),boundaries.end(),
                [](const auto &value){return !value->data_type().IsNumeric() && value->data_type()!=duckdb::LogicalType::INTERVAL;}))return {};
        const auto previous=prepared.find(frame.operator->());
        if(previous!=prepared.end())return previous->second==frame?std::nullopt:std::optional<Expr>{previous->second};
        // Reject structural/type failures before invoking either control. The
        // missing comparison proof is rebuilt from frozen literals below.
        const auto check=frame->check_input_data_types();
        require(check.is_success() || check.message=="NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND",
            "native Window frame control has an invalid source structure or type");
        const auto freeze=[&](const Expr &boundary,bool start)->Expr {
            if(access.cast<const c::SpecialFrameBoundary>(boundary))return boundary;
            require(boundary->resolved() && boundary->foldable() && boundary->deterministic() &&
                (rows?boundary->data_type()==duckdb::LogicalType::BIGINT:
                    (boundary->data_type().IsNumeric() || boundary->data_type()==duckdb::LogicalType::INTERVAL)),
                "native Window frame control requires its bound foldable native type");
            if(access.cast<const c::Literal>(boundary)) {
                require(rows?bool(native_frame_count_preceding(*frame,start)):bool(native_range_window_preceding(*frame,start)),
                    "native Window frame literal must be in its native domain");
                return boundary;
            }
            if (frame->native_frame_direction(start)!=c::NativeFrameDirection::Infer &&
                (rows ? native_frame_count_preceding(*frame,start) :
                    (boundary->data_type()==duckdb::LogicalType::INTERVAL?native_range_window_preceding(*frame,start):std::optional<bool>{})))
                return boundary; // Keep native initialization in its Window.
            auto value=compiler.evaluate_constant(boundary);
            require(value.type().EqualsIncludingCollation(boundary->data_type()) && (!rows || !value.IsNull()),
                "native Window frame control must evaluate to its native type, with non-NULL ROWS");
            if(rows) {
                const auto offset=value.GetValue<int64_t>();
                require(offset>=std::numeric_limits<int32_t>::min() && offset<=std::numeric_limits<int32_t>::max(),
                    "native ROWS frame control exceeds the source INTEGER offset domain");
            }
            auto literal=c::CurrentOrigin::with_origin(boundary->origin(),[&] {
                return c::NodeFactory<c::Literal>::make(access,std::move(value),boundary->type_annotations());
            });
            require(rows || bool(native_range_window_preceding(literal,start)),
                "native RANGE frame constant lacks a fixed native direction");
            literal->copy_tags_from(*boundary);return literal;
        };
        // Preserve source occurrence order and cache only the identical frame
        // object shared by several WindowExpressions, not equal expressions.
        auto lower=freeze(frame->lower(),true);auto upper=freeze(frame->upper(),false);
        auto result=frame;
        if(lower!=frame->lower() || upper!=frame->upper())
            result=access.cast<const c::SpecifiedWindowFrame>(frame->with_new_children({lower,upper}));
        result=compiler.bind_window_frame(result);
        require(result->resolved(),"native Window frame controls have an invalid bound comparison");
        if(result!=frame)result->copy_tags_from(*frame);
        prepared.emplace(frame.operator->(),result);
        return result==frame?std::nullopt:std::optional<Expr>{result};
    });
}
} // namespace lemo
