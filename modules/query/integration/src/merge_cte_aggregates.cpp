#include "merge_cte_aggregates.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/attribute_map.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/data_source_relation.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include <algorithm>
#include <limits>
#include <map>

namespace lemo {
namespace {
namespace c = catalyst;
using Plan = c::LogicalPlan::Ptr;
using Expr = c::Expression::Ptr;
using Row = c::Expression::Children;
using Attributes = c::LogicalPlan::Attributes;
using Function = execution::PlanningBorrow<const c::NativeAggregateFunction>;
using Ref = execution::PlanningBorrow<const c::CTERelationRef>;

bool independent_of_order(const Function &fn) {
    if (fn->sort_order_irrelevant()) return true;
    // DuckDB 2.0.0 GetAverageAggregate / BindDecimalAvg: for signed
    // 32/64-bit inputs the sum is exact in HUGEINT for every representable
    // uint64 count. Conversion to DOUBLE happens only at finalization.
    if (fn->definition()->name() != "avg" || fn->children().size() != 1 ||
            fn->data_type() != duckdb::LogicalType::DOUBLE) return false;
    const auto type = fn->children()[0]->data_type();
    using Id = duckdb::LogicalTypeId;
    if (type.id() != Id::INTEGER && type.id() != Id::BIGINT && type.id() != Id::DECIMAL) return false;
    return type.InternalType() == duckdb::PhysicalType::INT32 || type.InternalType() == duckdb::PhysicalType::INT64;
}

bool plain_type(const duckdb::LogicalType &type) {
    using Id = duckdb::LogicalTypeId;
    return type.IsIntegral() || type.id() == Id::DECIMAL || type.id() == Id::DATE ||
        type.id() == Id::BOOLEAN || (type.id() == Id::VARCHAR && !type.HasAlias() &&
            duckdb::StringType::GetCollation(type).empty());
}

bool safe_expression(const Expr &expr) {
    return expr->deterministic() && !expr->throwable() &&
        !expr->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) &&
        !expr->exists([](const Expr &item) { return bool(c::CurrentAccess::get().cast<const c::OuterReference>(item)); });
}

// Sharing may evaluate a column on rows previously eliminated by another
// reader. Only admit plain, total expressions over fixed relational inputs.
bool shareable(const Plan &plan) {
    auto access = c::CurrentAccess::get();
    if (const auto relation = access.cast<const c::DataSourceRelation>(plan)) {
        const auto table = access.cast<const NativeQueryTable>(relation->table());
        if (!table || relation->is_streaming()) return false;
        const auto &source = *table;
        return typeid(source) == typeid(NativeQueryTable);
    }
    if (const auto join = access.cast<const c::Join>(plan)) {
        if (!access.cast<const c::Inner>(join->join_type()) || !join->hint().is_empty()) return false;
    } else if (!access.cast<const c::SubqueryAlias>(plan) && !access.cast<const c::Project>(plan) &&
            !access.cast<const c::Filter>(plan)) return false;
    for (const auto &expr : plan->expressions()) if (!safe_expression(expr)) return false;
    for (const auto &child : plan->children()) if (!shareable(child)) return false;
    return true;
}

Expr unalias(const Expr &expr) {
    const auto alias = c::CurrentAccess::get().cast<const c::Alias>(expr);
    return alias ? alias->child() : expr;
}

struct Arm {
    Ref ref;
    Expr filter;
    Row values;
    std::vector<Function> functions;
};

struct Predicates : c::PredicateHelper {
    static Expr any(Row filters) {
        return build_balanced_predicate(std::move(filters), [](const Expr &left, const Expr &right) -> Expr {
            auto access = c::CurrentAccess::get();
            return c::NodeFactory<c::Or>::make(access, left, right);
        });
    }
};

// Follow each public output through the binding projections. Do not infer
// slot identity from display names, including names repeated across arms.
bool collect(Plan node, std::vector<Arm> &arms) {
    auto access = c::CurrentAccess::get();
    const auto output = node->output();
    Row fields(output.begin(), output.end());
    while (const auto project = access.cast<const c::Project>(node)) {
        const auto columns = project->project_list();
        if (columns.size() != fields.size() || project->output_set().size() != fields.size()) return false;
        for (auto &field : fields) {
            const auto attr = access.cast<const c::AttributeReference>(field);
            if (!attr) return false;
            const auto found = std::find_if(columns.begin(), columns.end(), [&](const auto &value) {
                return value->expr_id() == attr->expr_id();
            });
            if (found == columns.end()) return false;
            field = unalias(*found);
        }
        node = project->child();
    }
    if (const auto nested = access.cast<const c::Union>(node)) {
        const auto layout = nested->output();
        if (nested->by_name() || fields.size() != layout.size()) return false;
        for (size_t i = 0; i < fields.size(); ++i)
            if (!fields[i]->fast_equals(*layout[i])) return false;
        for (const auto &child : nested->children()) if (!collect(child, arms)) return false;
        return true;
    }
    const auto aggregate = access.cast<const c::Aggregate>(node);
    if (!aggregate || aggregate->hint() || aggregate->grouping_expressions().empty()) return false;
    Arm arm;
    auto input = aggregate->child();
    if (const auto filter = access.cast<const c::Filter>(input)) {
        arm.filter = filter->condition();
        if (!safe_expression(arm.filter)) return false;
        input = filter->child();
    }
    if (const auto alias = access.cast<const c::SubqueryAlias>(input)) input = alias->child();
    arm.ref = access.cast<const c::CTERelationRef>(input);
    if (!arm.ref || arm.ref->recursive() || arm.ref->is_streaming() ||
            (!arms.empty() && arms.front().ref->cte_id() != arm.ref->cte_id())) return false;

    const auto keys = aggregate->grouping_expressions();
    const auto named = aggregate->aggregate_expressions();
    if (aggregate->output_set().size() != named.size()) return false;
    arm.functions.resize(fields.size());
    for (size_t i = 0; i < fields.size(); ++i) {
        auto value = fields[i];
        if (const auto attr = access.cast<const c::AttributeReference>(value)) {
            const auto found = std::find_if(named.begin(), named.end(), [&](const auto &item) {
                return item->expr_id() == attr->expr_id();
            });
            if (found == named.end()) return false;
            value = unalias(*found);
        }
        if (const auto call = access.cast<const c::AggregateExpression>(value)) {
            const auto fn = access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
            if (!fn || !fn->deterministic() || !independent_of_order(fn) || call->is_distinct() ||
                    call->filter() || call->mode() != c::AggregateMode::Complete) return false;
            for (const auto &arg : fn->children())
                if (!access.cast<const c::AttributeReference>(arg) || !plain_type(arg->data_type())) return false;
            arm.functions[i] = fn;
        } else {
            if (const auto cast = access.cast<const c::Cast>(value)) {
                const auto literal = access.cast<const c::Literal>(cast->child());
                if (!literal || !literal->value().IsNull() || !cast->binding_matches_input()) return false;
                value = c::NodeFactory<c::Literal>::make(access, duckdb::Value(cast->data_type()), cast->type_annotations());
            }
            if (!plain_type(value->data_type()) || (!access.cast<const c::Literal>(value) &&
                    std::none_of(keys.begin(), keys.end(), [&](const Expr &key) { return key->fast_equals(*value); })))
                return false;
        }
        arm.values.push_back(value);
    }
    // Never remove a hidden aggregate or grouping key.
    for (const auto &item : named) {
        const auto value = unalias(item);
        if (std::none_of(arm.values.begin(), arm.values.end(), [&](const Expr &v) { return v == value; })) return false;
    }
    for (const auto &key : keys)
        if (!access.cast<const c::AttributeReference>(key) ||
                std::none_of(arm.values.begin(), arm.values.end(), [&](const Expr &v) { return key->fast_equals(*v); }))
            return false;
    arms.push_back(std::move(arm));
    return true;
}

bool align(Arm &arm, const Arm &first) {
    auto access = c::CurrentAccess::get();
    const auto source = arm.ref->output(), target = first.ref->output();
    if (source.size() != target.size() || source.size() != arm.ref->output_set().size()) return false;
    c::AttributeMap<c::AttributePtr>::Entries entries;
    for (size_t i = 0; i < source.size(); ++i) {
        if (source[i]->nullable() != target[i]->nullable() ||
                !source[i]->data_type().EqualsIncludingCollation(target[i]->data_type()) ||
                !c::same_type_annotations(source[i]->type_annotations(), target[i]->type_annotations())) return false;
        entries.emplace_back(source[i], target[i]);
    }
    const c::AttributeMap<c::AttributePtr> mapping(std::move(entries));
    const auto remap = [&](const Expr &expr) {
        return expr->transform([&](const Expr &value) -> std::optional<Expr> {
            if (const auto attr = access.cast<const c::AttributeReference>(value))
                if (const auto replacement = mapping.get(*attr)) return *replacement;
            return {};
        });
    };
    if (arm.filter) {
        if (!arm.filter->references().subset_of(arm.ref->output_set())) return false;
        arm.filter = remap(arm.filter);
    }
    for (size_t i = 0; i < arm.values.size(); ++i) {
        if (bool(arm.functions[i]) != bool(first.functions[i])) return false;
        if (arm.functions[i]) {
            if (!arm.functions[i]->definition()->equals(*first.functions[i]->definition())) return false;
            arm.functions[i] = access.cast<const c::NativeAggregateFunction>(remap(arm.functions[i]));
            if (!arm.functions[i]->resolved()) return false;
        } else arm.values[i] = remap(arm.values[i]);
    }
    return true;
}

Plan merge(const c::Union &branches, const c::WithCTE::Definitions &definitions) {
    auto access = c::CurrentAccess::get();
    if (branches.by_name()) return {};
    std::vector<Arm> arms;
    for (const auto &child : branches.children()) if (!collect(child, arms)) return {};
    if (arms.size() < 2) return {};
    const auto &first = arms.front();
    const auto owner = std::find_if(definitions.begin(), definitions.end(), [&](const auto &def) {
        return def->id() == first.ref->cte_id();
    });
    if (owner == definitions.end() || (*owner)->materialized() || !shareable((*owner)->child())) return {};
    for (auto &arm : arms) if (!align(arm, first)) return {};

    // As in Spark ResolveGroupingAnalytics, Expand supplies one grouping
    // tuple per arm. A separate discriminator preserves duplicate branches
    // and keeps a real NULL key distinct from a missing grouping key.
    const auto output = branches.output();
    c::Expand::Projections rows(arms.size());
    Attributes fields;
    Row grouping;
    c::Aggregate::AggregateList results;
    for (size_t i = 0; i < output.size(); ++i) {
        Expr result;
        if (const auto fn = first.functions[i]) {
            Row args;
            for (size_t j = 0; j < fn->children().size(); ++j) {
                const auto arg = access.cast<const c::AttributeReference>(fn->children()[j]);
                bool nullable = false;
                for (size_t k = 0; k < arms.size(); ++k) {
                    const auto inputs = arms[k].functions[i]->children();
                    if (inputs.size() != fn->children().size()) return {};
                    rows[k].push_back(inputs[j]);
                    nullable |= inputs[j]->nullable();
                }
                auto slot = access.cast<const c::Attribute>(arg->new_instance())->with_nullability(nullable);
                fields.push_back(slot);
                args.push_back(slot);
            }
            const auto bound = c::NodeFactory<c::NativeAggregateFunction>::make(access, std::move(args), fn->definition());
            result = c::NodeFactory<c::AggregateExpression>::make(access, bound, c::AggregateMode::Complete, false);
        } else {
            for (size_t k = 0; k < arms.size(); ++k) rows[k].push_back(arms[k].values[i]);
            auto slot = access.cast<const c::Attribute>(output[i]->new_instance());
            fields.push_back(slot);
            grouping.push_back(slot);
            result = slot;
        }
        const auto alias = c::NodeFactory<c::Alias>::make(access, result, output[i]->name(),
            output[i]->expr_id(), output[i]->qualifier(), std::optional<c::Metadata>(output[i]->metadata()));
        if (!alias->to_attribute()->fast_equals(*output[i])) return {};
        results.push_back(alias);
    }
    auto id = c::NodeFactory<c::AttributeReference>::make(access, "_branch", duckdb::LogicalType::BIGINT, false);
    fields.push_back(id);
    grouping.push_back(id);
    for (size_t k = 0; k < arms.size(); ++k)
        rows[k].push_back(c::NodeFactory<c::Literal>::make(access, duckdb::Value::BIGINT(static_cast<int64_t>(k))));

    // A row may belong to several arms, or none. Keep the original SQL
    // three-valued predicate on each expanded row, before aggregation.
    Plan source = first.ref;
    Row filters;
    for (const auto &arm : arms) if (arm.filter) filters.push_back(arm.filter);
    const bool filtered = !filters.empty();
    if (filters.size() == arms.size()) {
        // Push the union of the readers' row demands below Expand. One
        // unfiltered reader requires the whole input.
        source = c::NodeFactory<c::Filter>::make(access, Predicates::any(std::move(filters)), source);
    }
    if (filtered) {
        fields.push_back(c::NodeFactory<c::AttributeReference>::make(access, "_matches", duckdb::LogicalType::BOOLEAN, true));
        for (size_t k = 0; k < arms.size(); ++k)
            rows[k].push_back(arms[k].filter ? arms[k].filter : Expr(c::Literal::true_literal()));
    }
    Plan input = c::NodeFactory<c::Expand>::make(access, std::move(rows), fields, source);
    if (filtered) input = c::NodeFactory<c::Filter>::make(access, fields.back(), input);
    const auto merged = c::NodeFactory<c::Aggregate>::make(access, std::move(grouping), std::move(results), input);
    return merged->resolved() ? Plan(merged) : Plan{};
}

// Keep a grouped join once when its readers slice the same grouping key.
// The existing CTE pushdown rule owns the OR of the reader predicates and
// column pruning. The original predicates must remain at each reader.
bool grouped_join(const c::CTERelationDef &def, const std::vector<Ref> &refs, const Row &filters) {
    auto access = c::CurrentAccess::get();
    if (refs.size() < 2 || def.materialized() || def.under_subquery() ||
            def.original_plan_with_predicates() || !def.deterministic()) return false;
    const auto project = access.cast<const c::Project>(def.child());
    if (!project) return false;
    const auto aggregate = access.cast<const c::Aggregate>(project->child());
    if (!aggregate || aggregate->hint() || !shareable(aggregate->child()) ||
            !aggregate->child()->tree_pattern_bits().contains_pattern(c::TreePattern::JOIN)) return false;
    const auto keys = aggregate->grouping_expressions();
    if (keys.size() < 2) return false;
    for (const auto &key : keys)
        if (!access.cast<const c::AttributeReference>(key) || !plain_type(key->data_type())) return false;
    bool reduction = false;
    for (const auto &item : aggregate->aggregate_expressions()) {
        const auto value = unalias(item);
        if (access.cast<const c::AttributeReference>(value)) continue;
        const auto call = access.cast<const c::AggregateExpression>(value);
        if (!call || call->is_distinct() || call->filter() || call->mode() != c::AggregateMode::Complete) return false;
        const auto fn = access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
        // Require the native order/overflow proof even for the largest
        // signed cardinality. INT32/64 sums also fit HUGEINT at UINT64_MAX
        // contributions, including DECIMAL inputs up to precision 18.
        if (!fn || !fn->sort_order_irrelevant(std::numeric_limits<int64_t>::max())) return false;
        const auto name = fn->definition()->name();
        if (name != "count" && name != "count_star" && name != "sum") return false;
        for (const auto &arg : fn->children()) {
            if (!access.cast<const c::AttributeReference>(arg) || !plain_type(arg->data_type())) return false;
            if (name == "sum" && arg->data_type().InternalType() != duckdb::PhysicalType::INT32 &&
                    arg->data_type().InternalType() != duckdb::PhysicalType::INT64) return false;
        }
        reduction = true;
    }
    if (!reduction) return false;
    const auto columns = project->project_list();
    for (const auto &item : columns) {
        auto value = unalias(item);
        // PG exposes DECIMAL sums with an explicit same-type cast.
        if (const auto cast = access.cast<const c::Cast>(value)) {
            if (!cast->binding_matches_input() || !cast->data_type().EqualsIncludingCollation(cast->child()->data_type()))
                return false;
            value = cast->child();
        }
        if (!access.cast<const c::AttributeReference>(value)) return false;
    }
    for (size_t i = 0; i < columns.size(); ++i) {
        const auto column = unalias(columns[i]);
        if (std::none_of(keys.begin(), keys.end(), [&](const Expr &k) { return k->semantic_equals(*column); })) continue;
        Expr first;
        bool all = true, different = false;
        for (const auto &ref : refs) {
            const auto output = ref->output();
            if (output.size() != columns.size() || ref->recursive() || ref->is_streaming()) return false;
            Expr slice;
            for (const auto &term : filters) {
                const auto eq = access.cast<const c::EqualTo>(term);
                if (!eq) continue;
                const auto other = eq->left()->semantic_equals(*output[i]) ? eq->right() :
                    eq->right()->semantic_equals(*output[i]) ? eq->left() : Expr{};
                if (!other) continue;
                const auto cast = access.cast<const c::Cast>(other);
                if (access.cast<const c::Literal>(cast ? cast->child() : other) && safe_expression(other)) {
                    slice = other;
                    break;
                }
            }
            if (!slice) { all = false; break; }
            if (!first) first = slice;
            else if (!first->semantic_equals(*slice)) different = true;
        }
        if (all && different) return true;
    }
    return false;
}

Plan share_grouped_joins(const c::WithCTE &with) {
    auto access = c::CurrentAccess::get();
    if (with.tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION)) return {};
    auto body = with.plan();
    while (access.cast<const c::Sort>(body) || access.cast<const c::Project>(body)) body = body->children()[0];
    const auto filter = access.cast<const c::Filter>(body);
    if (!filter || !access.cast<const c::Join>(filter->child())) return {};
    std::map<int64_t, std::vector<Ref>> readers;
    const auto visit = [&](auto &self, const Plan &node) -> bool {
        if (const auto join = access.cast<const c::Join>(node))
            return access.cast<const c::Inner>(join->join_type()) && join->hint().is_empty() &&
                self(self, join->left()) && self(self, join->right());
        const auto alias = access.cast<const c::SubqueryAlias>(node);
        const auto ref = access.cast<const c::CTERelationRef>(alias ? alias->child() : node);
        if (!ref) return false;
        readers[ref->cte_id()].push_back(ref);
        return true;
    };
    if (!visit(visit, filter->child())) return {};
    const auto terms = Predicates::split_conjunctive_predicates(filter->condition());
    c::WithCTE::Definitions defs;
    bool changed = false;
    for (const auto &def : with.cte_defs()) {
        if (def->child()->tree_pattern_bits().contains_pattern(c::TreePattern::CTE)) return {};
        if (grouped_join(*def, readers[def->id()], terms)) {
            auto copy = c::NodeFactory<c::CTERelationDef>::make(access, def->child(), def->id());
            copy->copy_tags_from(*def);
            copy->set_tag_value(c::InlineCTE::prefer_shared_aggregate, true);
            defs.push_back(copy);
            changed = true;
        } else defs.push_back(def);
    }
    if (!changed) return {};
    return c::NodeFactory<c::WithCTE>::make(access, with.plan(), std::move(defs));
}
} // namespace

MergeCTEAggregates::Ptr MergeCTEAggregates::apply(const Ptr &plan) const {
    auto access = c::CurrentAccess::get();
    const auto with = access.cast<const c::WithCTE>(plan);
    if (!with || !with->resolved()) return plan;
    if (!with->tree_pattern_bits().contains_pattern(c::TreePattern::UNION)) {
        if (exchange_reuse_) {
            if (auto shared = share_grouped_joins(*with)) return shared;
        }
        return plan;
    }
    auto body = with->plan()->transform_down([&](const Plan &node) -> std::optional<Plan> {
        if (const auto branches = access.cast<const c::Union>(node))
            if (auto merged = merge(*branches, with->cte_defs())) return merged;
        return {};
    });
    if (body == with->plan()) return plan;
    const auto original = with->children();
    c::LogicalPlan::Children children(original.begin(), original.end());
    children.back() = body;
    return with->with_new_children(std::move(children));
}
} // namespace lemo
