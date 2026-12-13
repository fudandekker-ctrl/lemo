#include <duckdb/main/connection.hpp>
#include <unordered_set>
#include <unordered_map>
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include <algorithm>
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_inline_table.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_sort.hpp"
#include "lemo/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/virtual_column.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include <map>
#include <limits>
#include <set>
namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
using Expr = c::Expression::Ptr;
using LP = c::LogicalPlan::Ptr;
using Attributes = c::LogicalPlan::Attributes;
struct GroupingContext {
    c::Expression::Children groups;
    c::AttributePtr gid;
    Attributes public_output;
};
void require_grouping_id_profile(const Expr &expression) {
    expression->foreach([](const Expr &value) {
        if (const auto id = c::CurrentAccess::get().cast<const c::GroupingID>(value))
            require(id->data_type() == d::LogicalType::BIGINT, "native grouping sets requires the BIGINT grouping-id profile");
    });
}
c::NamedExpressionPtr grouping_output(const Expr &value, const c::NamedExpressionPtr &original) {
    auto access = c::CurrentAccess::get();
    const auto alias = access.cast<const c::Alias>(value);
    return c::NodeFactory<c::Alias>::make(access, alias ? alias->child() : value,
        original->name(), original->expr_id(), original->qualifier(), original->metadata());
}
LP restore_grouping_output(const LP &branch, const c::Aggregate &original) {
    auto access = c::CurrentAccess::get();
    const auto fields = branch->output();
    require(fields.size() == original.aggregate_expressions().size() + 1, "native grouping output width changed");
    c::Project::ProjectList projected;
    const auto outputs = original.aggregate_expressions();
    for (size_t i = 0; i < outputs.size(); ++i) {
        const auto &field = fields[i];
        const auto &expected = outputs[i];
        if (field->expr_id() == expected->expr_id() && field->name() == expected->name() &&
                field->qualifier() == expected->qualifier() && field->metadata() == expected->metadata())
            projected.push_back(field);
        else
            projected.push_back(grouping_output(field, expected));
    }
    projected.push_back(fields.back());
    return c::NodeFactory<c::Project>::make(access, std::move(projected), branch);
}
Expr prepare_grouping_operations(d::Connection &connection, const Expr &expression) {
    return expression->transform_up([&](const Expr &value) -> std::optional<Expr> {
        auto access = c::CurrentAccess::get();
        if (!value->children_resolved()) return {};
        if (const auto arithmetic = access.cast<const c::BinaryArithmetic>(value);
                arithmetic && c::is_bitwise_arithmetic(arithmetic->kind()) && !arithmetic->function())
            return bind_native_binary_arithmetic(connection, arithmetic);
        if (const auto cast = access.cast<const c::Cast>(value); cast && !cast->native_binding())
            return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(cast);
        return {};
    });
}
LP prepare_grouping_operations(d::Connection &connection, const LP &plan) {
    return plan->transform_up([&](const LP &node) -> std::optional<LP> {
        return node->map_expressions([&](const Expr &expression) { return prepare_grouping_operations(connection, expression); });
    });
}
LP public_grouping_output(const LP &plan, const GroupingContext &context) {
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<c::Project>::make(access,
        c::Project::ProjectList(context.public_output.begin(), context.public_output.end()), plan);
}
// A marker creates the group but never contributes an input to an aggregate.
LP seed_empty_grouping_sets(const c::Aggregate &aggregate, const c::Expand &expand,
        const c::BaseGroupingSets::Groups &sets, size_t key_offset) {
    auto access = c::CurrentAccess::get();
    auto fields = expand.output();
    auto projections = expand.projections();
    const auto marker = c::NodeFactory<c::AttributeReference>::make(access,
        "_grouping_live_input", d::LogicalType::BOOLEAN, false);
    for (auto &projection : projections) projection.push_back(c::Literal::true_literal());
    fields.push_back(marker);
    const auto live = c::NodeFactory<c::Expand>::make(access, projections, fields, expand.child());
    c::Expand::Projections seed_rows;
    for (size_t i = 0; i < sets.size(); ++i) {
        if (!sets[i].empty()) continue;
        c::Expression::Children row;
        for (size_t j = 0; j < fields.size(); ++j) {
            Expr value = c::Literal::false_literal();
            if (j < key_offset)
                value = c::NodeFactory<c::Literal>::make(access, d::Value(fields[j]->data_type()), fields[j]->type_annotations());
            else if (j < projections[i].size() - 1)
                value = projections[i][j];
            row.push_back(value);
        }
        seed_rows.push_back(std::move(row));
    }
    Attributes seed_fields;
    for (size_t j = 0; j < fields.size(); ++j) {
        auto field = access.cast<const c::Attribute>(fields[j]->new_instance());
        seed_fields.push_back(j < key_offset ? field->with_nullability(true) : field);
    }
    const auto seed = c::NodeFactory<c::Expand>::make(access, std::move(seed_rows), std::move(seed_fields),
        c::NodeFactory<c::OneRowRelation>::make(access));
    const auto united = c::NodeFactory<c::Union>::make(access, live, seed);
    const auto input = united->output();
    const auto remap = [&](const Expr &expression) {
        return expression->transform_up([&](const Expr &value) -> std::optional<Expr> {
            const auto attr = access.cast<const c::AttributeReference>(value);
            if (!attr) return {};
            for (const auto &field : input) if (field->expr_id() == attr->expr_id()) return field;
            return {};
        });
    };
    const auto guard = [&](const Expr &value, const Expr &otherwise) {
        return c::NodeFactory<c::If>::make(access, marker, value, otherwise);
    };
    c::Aggregate::AggregateList outputs;
    for (const auto &named : aggregate.aggregate_expressions()) {
        const auto rewritten = remap(named)->transform_down([&](const Expr &value) -> std::optional<Expr> {
            const auto call = access.cast<const c::AggregateExpression>(value);
            if (!call) return {};
            const auto function = access.cast<const c::AggregateFunction>(call->aggregate_function()->map_children([&](const Expr &arg) -> Expr {
                return guard(arg, c::NodeFactory<c::Literal>::make(access, d::Value(arg->data_type()), arg->type_annotations()));
            }));
            const Expr filter = call->filter() ? Expr(guard(*call->filter(), c::Literal::false_literal())) : Expr(marker);
            return c::NodeFactory<c::AggregateExpression>::make(access, function, call->mode(),
                call->is_distinct(), filter, call->result_id());
        });
        outputs.push_back(access.cast<const c::NamedExpression>(rewritten));
    }
    c::LogicalPlan::Expressions grouping;
    for (const auto &key : aggregate.grouping_expressions()) grouping.push_back(remap(key));
    return c::NodeFactory<c::Aggregate>::make(access, std::move(grouping), std::move(outputs), united);
}

}
c::LogicalPlan::Ptr lower_native_grouping_sets(d::Connection &connection, const LP &plan) {
    require(bool(plan), "null native grouping sets plan");
    auto access = c::CurrentAccess::get();
    std::unordered_map<const c::LogicalPlan *, GroupingContext> contexts;
    auto lowered = plan->transform_up([&](const LP &node) -> std::optional<LP> {
        auto working = node->transform_expressions_up([&](const Expr &expression) -> std::optional<Expr> {
            const auto query = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(expression);
            if (!query) return {};
            // QueryPlan's ordinary tree traversal does not enter embedded
            // plans. Each subquery needs its own grouping context and public
            // root projection: its private gid must never become a result
            // column or capture the enclosing aggregate's gid.
            const auto prepared = lower_native_grouping_sets(connection, query->plan());
            if (prepared == query->plan()) return {};
            const auto result = query->with_new_plan(prepared);
            result->copy_tags_from(*query);
            return result;
        });
        const auto children = node->children();
        const bool carries = children.size() == 1 && contexts.count(&*children[0]) &&
            (access.cast<const c::Project>(node) || access.cast<const c::Filter>(node) || access.cast<const c::SubqueryAlias>(node) ||
             access.cast<const c::Sort>(node) || access.cast<const c::LocalLimit>(node) || access.cast<const c::GlobalLimit>(node) ||
             access.cast<const c::Offset>(node) || access.cast<const c::Repartition>(node) || access.cast<const c::RepartitionByExpression>(node));
        std::optional<GroupingContext> inherited;
        if (carries) inherited = contexts.at(&*children[0]);
        else {
            c::LogicalPlan::Children visible_children(children.begin(), children.end());
            bool changed = false;
            for (size_t i = 0; i < children.size(); ++i) {
                const auto found = contexts.find(&*children[i]);
                if (found != contexts.end()) { visible_children[i] = public_grouping_output(children[i], found->second); changed = true; }
            }
            if (changed) working = working->with_new_children(std::move(visible_children));
        }
        Attributes visible;
        for (const auto &child : working->children()) { const auto output = child->output(); visible.insert(visible.end(), output.begin(), output.end()); }
        working = working->map_expressions([&](const Expr &expression) {
            if (inherited) require_grouping_id_profile(expression);
            auto result = inherited ? c::ResolveGroupingAnalytics::replace_grouping_func(expression, inherited->groups, inherited->gid) : expression;
            result = result->transform_down([&](const Expr &value) -> std::optional<Expr> {
                const auto attribute = access.cast<const c::AttributeReference>(value);
                if (!attribute) return {};
                const auto found = std::find_if(visible.begin(), visible.end(), [&](const auto &field) { return field->expr_id() == attribute->expr_id(); });
                if (found == visible.end() || (*found)->nullable() == attribute->nullable()) return {};
                return attribute->with_nullability((*found)->nullable());
            });
            return inherited ? prepare_grouping_operations(connection, result) : result;
        });
        if (inherited) {
            if (const auto project = access.cast<const c::Project>(working)) {
                inherited->public_output = project->output();
                auto projected = project->project_list().to_vector(); projected.push_back(inherited->gid);
                working = c::NodeFactory<c::Project>::make(access, std::move(projected), project->child());
                working->copy_tags_from(*node);
            } else if (const auto sort = access.cast<const c::Sort>(working)) {
                const auto original = access.cast<const c::Sort>(node);
                const auto input_output = sort->child()->output();
                c::Project::ProjectList projected(input_output.begin(), input_output.end());
                const auto kept = projected;
                c::SortOrder::Ordering orders;
                for (size_t i = 0; i < sort->order().size(); ++i) {
                    auto order = sort->order()[i];
                    if (c::ResolveGroupingAnalytics::has_grouping_function(original->order()[i])) {
                        require(order->same_order_expressions().empty(), "native GROUPING sort requires its actual single ordering key");
                        auto key = c::NodeFactory<c::Alias>::make(access, order->child(), "_grouping_sort_key_" + std::to_string(i));
                        projected.push_back(key);
                        order = CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_order(
                            c::NodeFactory<c::SortOrder>::make(access, key->to_attribute(), order->direction(), order->null_ordering()));
                    }
                    orders.push_back(order);
                }
                if (projected.size() != kept.size()) {
                    auto input = c::NodeFactory<c::Project>::make(access, std::move(projected), sort->child());
                    auto ordered = c::NodeFactory<c::Sort>::make(access, std::move(orders), sort->global(), input, sort->hint());
                    ordered->copy_tags_from(*sort);
                    working = c::NodeFactory<c::Project>::make(access, kept, ordered);
                    working->copy_tags_from(*node);
                }
            }
            if (!access.cast<const c::Project>(node)) {
                inherited->public_output = working->output();
                auto &fields = inherited->public_output;
                fields.erase(std::remove_if(fields.begin(), fields.end(), [&](const auto &field) { return field->expr_id() == inherited->gid->expr_id(); }), fields.end());
            }
            for (const auto &field : working->output()) if (field->expr_id() == inherited->gid->expr_id()) inherited->gid = field;
            contexts.insert_or_assign(&*working, *inherited);
            return working;
        }
        const auto aggregate = access.cast<const c::Aggregate>(working);
        if (!aggregate) return working == node ? std::optional<LP>{} : std::optional<LP>{working};
        // Check the raw source key domain before unapply materializes CUBE's
        // power set or a Cartesian product of grouping descriptions.
        c::Expression::Children raw_groups;
        bool analytics = false, prepared = true;
        for (const auto &expression : aggregate->grouping_expressions()) {
            const auto grouping = access.cast<const c::BaseGroupingSets>(expression);
            analytics |= bool(grouping);
            if (grouping && !grouping->children_resolved()) { prepared = false; continue; }
            prepared &= expression->resolved() || bool(grouping);
            const auto keys = grouping ? grouping->group_by_exprs() : c::Expression::Children{expression};
            raw_groups.insert(raw_groups.end(), keys.begin(), keys.end());
        }
        if (analytics && prepared && c::BaseGroupingSets::distinct_group_by_exprs(raw_groups).size() > 64)
            throw c::QueryCompilationErrors::grouping_size_too_large_error(64);
        const auto groups = c::GroupingAnalytics::unapply(aggregate->grouping_expressions());
        if (!groups) return working == node ? std::optional<LP>{} : std::optional<LP>{working};
        if (groups->group_by_exprs.size() > 64) throw c::QueryCompilationErrors::grouping_size_too_large_error(64);
        for (const auto &group : groups->group_by_exprs)
            require(group && group->resolved() && group->deterministic(),
                "native grouping sets requires prepared deterministic grouping expressions");
        // Source constructExpand evaluates keys in its child Project before
        // expanding only attributes/typed NULLs. Native exceptions belong to
        // that Project; no TRY or nonthrowing claim is attached to the key.
        for (const auto &result : aggregate->aggregate_expressions()) require_grouping_id_profile(result);
        auto gid = c::NodeFactory<c::AttributeReference>::make(access, c::VirtualColumn::grouping_id_name, d::LogicalType::BIGINT, false);
        auto outputs = aggregate->aggregate_expressions();
        outputs.push_back(c::NodeFactory<c::Alias>::make(access, c::NodeFactory<c::GroupingID>::make(access, c::Expression::Children{}), gid->name(), gid->expr_id()));
        const auto descriptor = c::ResolveGroupingAnalytics::expand_grouping_aggregate(*groups, outputs, aggregate->child());
        LP result;
        if (groups->selected_group_by_exprs.empty()) {
            auto fields = aggregate->output(); fields.push_back(gid);
            result = c::NodeFactory<c::LocalRelation>::make(access, std::move(fields));
        } else {
            const auto expand = access.cast<const c::Expand>(descriptor->child());
            require(bool(expand), "source grouping descriptor lost Expand");
            const bool needs_seed = std::any_of(groups->selected_group_by_exprs.begin(), groups->selected_group_by_exprs.end(),
                [](const auto &selected) { return selected.empty(); });
            const auto seeded = needs_seed ? seed_empty_grouping_sets(*descriptor, *expand,
                groups->selected_group_by_exprs, aggregate->child()->output().size()) : LP(descriptor);
            result = restore_grouping_output(prepare_grouping_operations(connection, seeded), *aggregate);
        }
        const auto output = result->output();
        Attributes public_output(output.begin(), output.end() - 1);
        contexts.insert_or_assign(&*result, GroupingContext{groups->group_by_exprs, output.back(), std::move(public_output)});
        result->copy_tags_from(*aggregate);
        return result;
    });
    const auto context = contexts.find(&*lowered);
    return context == contexts.end() ? lowered : public_grouping_output(lowered, context->second);
}
c::LogicalPlan::Ptr lower_native_count_grouping_sets(const c::LogicalPlan::Ptr &plan) {
    require(bool(plan), "null native grouping sets plan");
    std::unordered_set<const c::LogicalPlan *> adapted;
    return plan->transform_up([&](const c::LogicalPlan::Ptr &node) -> std::optional<c::LogicalPlan::Ptr> {
        const auto children = node->children();
        const bool upper = std::any_of(children.begin(),children.end(),[&](const auto &child) {return adapted.count(&*child);});
        if (upper) {
            require(children.size() == 1 && (c::CurrentAccess::get().cast<const c::Project>(node) ||
                c::CurrentAccess::get().cast<const c::Filter>(node)),
                "native grouping sets consumers require Project/Filter");
            const auto visible = children[0]->output();
            auto rewritten = node->map_expressions([&](const c::Expression::Ptr &expression) {
                return expression->transform_down([&](const c::Expression::Ptr &value) -> std::optional<c::Expression::Ptr> {
                    const auto attribute = c::CurrentAccess::get().cast<const c::AttributeReference>(value);
                    if (!attribute) return {};
                    const auto found = std::find_if(visible.begin(),visible.end(),[&](const auto &input) {return input->expr_id() == attribute->expr_id();});
                    if (found == visible.end() || (*found)->nullable() == attribute->nullable()) return {};
                    return attribute->with_nullability((*found)->nullable());
                });
            });
            adapted.insert(&*rewritten);return rewritten;
        }
        const auto aggregate = c::CurrentAccess::get().cast<const c::Aggregate>(node);
        if (!aggregate || aggregate->grouping_expressions().size() != 1) return {};
        const auto grouping = aggregate->grouping_expressions()[0];
        const auto sets = c::CurrentAccess::get().cast<const c::BaseGroupingSets>(grouping);
        if (!sets) return {};
        const auto raw = sets->grouping_sets();
        if (const auto explicit_sets = c::CurrentAccess::get().cast<const c::GroupingSets>(grouping)) {
            require(explicit_sets->user_given_group_by_exprs().empty() && !explicit_sets->legacy_appended_user_group_by(),
                "native grouping sets excludes appended user grouping expressions");
            require(raw.size() == 2 && raw[0].size() == 1 && raw[1].empty(),
                "native grouping sets requires exactly ((key), ())");
        } else {
            require((c::CurrentAccess::get().cast<const c::Rollup>(grouping) ||
                c::CurrentAccess::get().cast<const c::Cube>(grouping)) && raw.size() == 1 && raw[0].size() == 1,
                "native ROLLUP/CUBE requires one grouping unit with one column");
        }
        // Bound the raw domain before Cube expands its power set. The original
        // Spark node owns expansion; this adapter only admits the single-key case.
        const auto selected = sets->selected_group_by_exprs();
        require(selected.size() == 2 && selected[0].size() == 1 && selected[1].empty(),
            "native grouping analytics requires exactly ((key), ()) after expansion");
        const auto key = c::CurrentAccess::get().cast<const c::AttributeReference>(selected[0][0]);
        require(key && key->resolved() && key->deterministic(), "native grouping sets requires one bound grouping column");
        auto seed = aggregate->child();
        while (c::CurrentAccess::get().cast<const c::Project>(seed) || c::CurrentAccess::get().cast<const c::Filter>(seed) ||
                c::CurrentAccess::get().cast<const c::SubqueryAlias>(seed)) {
            for (const auto &expression : seed->expressions())
                require(expression && expression->deterministic(), "native grouping sets requires deterministic input");
            require(seed->children().size() == 1, "native grouping sets seed arity");
            seed = seed->children()[0];
        }
        require(c::CurrentAccess::get().cast<const c::DataSourceV2Relation>(seed) ||
            c::CurrentAccess::get().cast<const c::DataSourceV2ScanRelation>(seed),
            "native grouping sets requires its actual fixed-source input");
        auto access = c::CurrentAccess::get();
        c::Aggregate::AggregateList grouped, total;
        size_t counts = 0;
        for (const auto &named : aggregate->aggregate_expressions()) {
            const auto alias = access.cast<const c::Alias>(named);
            const c::Expression::Ptr value = alias ? alias->child() : c::Expression::Ptr(named);
            const auto count = access.cast<const c::AggregateExpression>(value);
            c::Expression::Ptr left, right;
            if (count) {
                require(count->mode() == c::AggregateMode::Complete && !count->is_distinct() && !count->filter() &&
                    native_count_role(*count->aggregate_function()) != NativeCountRole::None,
                    "native grouping sets supports ordinary bound COUNT only");
                const auto arguments = count->aggregate_function()->children();
                require(arguments.empty() || (arguments.size() == 1 && access.cast<const c::AttributeReference>(arguments[0])),
                    "native grouping sets COUNT requires a column argument");
                ++counts;left = value;right = value;
            } else if (const auto flag = access.cast<const c::Grouping>(value)) {
                require(flag->child()->semantic_equals(*key) && flag->data_type() == d::LogicalType::BIGINT,
                    "native GROUPING requires the actual single grouping column and BIGINT result");
                left = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0));
                right = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1));
            } else if (const auto id = access.cast<const c::GroupingID>(value)) {
                const auto arguments = id->group_by_exprs();
                require(arguments.empty() || (arguments.size() == 1 && arguments[0]->semantic_equals(*key)),
                    "native grouping_id differs from the grouping column");
                require(id->data_type() == d::LogicalType::BIGINT, "native grouping_id requires BIGINT");
                left = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(0));
                right = c::NodeFactory<c::Literal>::make(access,d::Value::BIGINT(1));
            } else {
                require(value->semantic_equals(*key), "native grouping sets output requires key, grouping_id or COUNT");
                left = key;right = c::NodeFactory<c::Literal>::make(access,d::Value(key->data_type()));
            }
            grouped.push_back(c::NodeFactory<c::Alias>::make(access,left,named->name(),named->expr_id(),named->qualifier(),std::optional<c::Metadata>(named->metadata())));
            total.push_back(c::NodeFactory<c::Alias>::make(access,right,named->name(),named->expr_id(),named->qualifier(),std::optional<c::Metadata>(named->metadata())));
        }
        require(counts > 0, "native grouping sets requires COUNT results");
        const auto local = c::NodeFactory<c::Aggregate>::make(access,c::LogicalPlan::Expressions{key},grouped,aggregate->child());
        const auto global = c::NodeFactory<c::Aggregate>::make(access,c::LogicalPlan::Expressions{},total,aggregate->child());
        const auto united = c::NodeFactory<c::Union>::make(access,std::vector<c::LogicalPlan::Ptr>{local,global});
        adapted.insert(&*united);return united;
    });
}
} // namespace lemo
