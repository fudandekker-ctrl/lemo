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
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/update_fields.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <unordered_map>
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/sql/internal/sql_conf.hpp"

namespace lemo::catalyst {
namespace {
class SimplifyExtractValueExecutor final : public RuleExecutor<LogicalPlan> {
private:
    struct GCArgs { std::tuple<CollapseProjectOptionsStored> fields; };
    friend struct NodeFactory<SimplifyExtractValueExecutor>;
    static GCArgs prepare(PlanningOwnerAccess &access, CollapseProjectOptions options) {
        return {{FieldCodec<CollapseProjectOptions>::store(access, std::move(options))}};
    }
public:
    SimplifyExtractValueExecutor(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RuleExecutor(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
protected:
    std::string name() const override { return "org.apache.spark.sql.catalyst.optimizer.CollapseProject.SimplifyExtractValueExecutor"; }
    std::vector<Batch> batches() const override {
        auto access = CurrentAccess::get();
        const auto options = options_value();
        return {{"SimplifyExtractValueOps", fixed_point(10), {
            NodeFactory<SimplifyExtractValueOps>::make(access, options.equality, options.map_keys),
            NodeFactory<ConstantFolding>::make(access, options.constant_evaluator),
            NodeFactory<SimplifyConditionals>::make(access, options.null_safe_equality)}}};
    }
private:
    CollapseProjectOptions options_value() const { auto access = CurrentAccess::get(); return FieldRead<CollapseProjectOptionsStored>::read(access, fields_.get<0>()); }
    PlanningFields<CollapseProjectOptionsStored> fields_;
};
struct StructuralAttributeHash { size_t operator()(const AttributePtr &attribute) const { return attribute->hash_code(); } };
struct StructuralAttributeEquals { bool operator()(const AttributePtr &a, const AttributePtr &b) const { return a->fast_equals(*b); } };
template<class Nodes> Expression::Children expressions(const Nodes &list) { return {list.begin(), list.end()}; }
AttributePtr extract_only_ref(Expression::Ptr expression) {
    while (true) {
        if (const auto *alias = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) expression = alias->child();
        else if (dynamic_cast<const ExtractValue *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) expression = expression->children()[0];
        else return CurrentAccess::get().cast<const Attribute>(expression);
    }
}
PlanningBorrow<const Project> copy_project(const Project &lower, CollapseProject::NamedList list) {
    auto options = lower.projection_options();
    options.empty_to_null_ordering_compatible = false;
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(list), lower.child(), options); }();
}
}
bool CollapseProject::is_cheap(const Expression::Ptr &expression) {
    if (dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const OuterReference *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) return true;
    if (expression->foldable()) return true;
    if (CurrentAccess::get().cast<const NativeScalarUDF>(expression)) {
        if (!lemo::sql::internal::SQLConf::get()->avoid_collapse_udf_with_expensive_expr()) return true;
        const auto children = expression->children();
        return std::all_of(children.begin(), children.end(), is_cheap);
    }
    // Generic native calls do not acquire the source NativeScalarUDF exception.
    if (dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const ExtractValue *>([&] { const auto planning_checked_borrow = expression; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        return std::all_of(expression->children().begin(), expression->children().end(), is_cheap);
    return false;
}
Expression::Ptr CollapseProject::simplify_extract_values(const Expression::Ptr &expression) const {
    auto fake = [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, NamedList{[&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, expression, "fake"); }()},
        [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, LogicalPlan::Attributes{}); }()); }();
    const auto optimized = CurrentAccess::get().cast<const Project>([&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyExtractValueExecutor>::make(access, options_value()); }()->execute(fake));
    return CurrentAccess::get().cast<const Alias>(optimized->project_list()[0])->child();
}
bool CollapseProject::find_noncheap_accesses(const Expression::Ptr &consumer, const AttributePtr &ref,
    const Expression::Ptr &producer, bool &noncheap_seen) const {
    const auto visit = [&] { const bool previous = noncheap_seen; noncheap_seen = true; return previous; };
    if (const auto *attribute = dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = consumer; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
        if (attribute->semantic_equals(*ref)) return visit();
    if (const auto attribute = extract_only_ref(consumer); attribute && attribute->semantic_equals(*ref)) {
        const auto inlined = consumer->transform_up([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (const auto *attribute_node = dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                if (attribute_node->semantic_equals(*ref)) return producer;
            return {};
        });
        return !is_cheap(simplify_extract_values(inlined)) && visit();
    }
    return std::any_of(consumer->children().begin(), consumer->children().end(), [&](const auto &child) {
        return find_noncheap_accesses(child, ref, producer, noncheap_seen);
    });
}
bool CollapseProject::can_collapse_expressions(const Expression::Children &consumers, const NamedList &producers, bool always_inline) const {
    return can_collapse_expressions(consumers, get_alias_map(producers), always_inline);
}
bool CollapseProject::can_collapse_expressions(const Expression::Children &consumers, const ProducerAliases &producers, bool always_inline) const {
    ProducerMap::Entries entries;
    for (const auto &entry : producers.iterator()) entries.emplace_back(entry.first, entry.second);
    return can_collapse_expressions(consumers, ProducerMap(std::move(entries)), always_inline);
}
bool CollapseProject::can_collapse_expressions(const Expression::Children &consumers, const ProducerMap &producers, bool always_inline) const {
    std::unordered_map<AttributePtr, size_t, StructuralAttributeHash, StructuralAttributeEquals> counts;
    for (const auto &consumer : consumers) {
        bool relevant = false;
        const auto references = consumer->references();
        for (const auto &reference : references.iterator()) relevant |= producers.contains(*reference);
        if (!relevant) continue;
        consumer->foreach([&](const Expression::Ptr &node) {
            if (auto reference = CurrentAccess::get().cast<const Attribute>(node)) {
                ++counts[reference];
            }
        });
    }
    for (const auto &entry : counts) {
        const auto &reference = entry.first;
        const auto producer = producers.get_or_else(*reference, [&]() -> Expression::Ptr { return reference; });
        // A single use can be under an unselected CASE branch. Inlining a
        // throwing producer there removes its original eager evaluation.
        // always_inline overrides cost, never native error qualification.
        if (!producer->deterministic() || producer->throwable()) return false;
        if (entry.second == 1 || always_inline) continue;
        const auto trimmed = trim_aliases(producer);
        if (dynamic_cast<const CreateNamedStruct *>([&] { const auto planning_checked_borrow = trimmed; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const UpdateFields *>([&] { const auto planning_checked_borrow = trimmed; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
            dynamic_cast<const CreateMap *>([&] { const auto planning_checked_borrow = trimmed; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const CreateArray *>([&] { const auto planning_checked_borrow = trimmed; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            bool noncheap_seen = false;
            for (const auto &consumer : consumers) {
                if (consumer->references().contains(*reference) && find_noncheap_accesses(consumer, reference, trimmed, noncheap_seen)) return false;
            }
        } else if (!is_cheap(trimmed)) return false;
    }
    return true;
}
CollapseProject::NamedList CollapseProject::build_cleaned_project_list(const NamedList &upper, const NamedList &lower) {
    const auto aliases = get_alias_map(lower);
    NamedList result;
    for (const auto &expression : upper) result.push_back(replace_alias_but_keep_name(expression, aliases));
    return result;
}
bool CollapseProject::is_renaming(const NamedList &upper, const NamedList &lower) {
    if (upper.size() != lower.size()) return false;
    for (size_t i = 0; i < upper.size(); ++i) {
        if (upper[i]->semantic_equals(*lower[i])) continue;
        const auto *alias = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = upper[i]; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
        const auto *attribute = alias ? dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) : nullptr;
        if (!attribute || !attribute->metadata().empty() || attribute->name() != lower[i]->name()) return false;
    }
    return true;
}
LogicalPlan::Ptr CollapseProject::apply(const Ptr &plan) const { return apply(plan, options_value().always_inline); }
LogicalPlan::Ptr CollapseProject::apply(const Ptr &plan, bool always_inline) const {
    if (!plan) throw std::invalid_argument("null project collapse plan");
    auto access = CurrentAccess::get();
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::PROJECT); },
        rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto upper = access.cast<const Project>(node);
        if (!upper) return {};
        const auto upper_view = upper->project_list();
        const NamedList upper_fields(upper_view.begin(), upper_view.end());
        if (const auto lower = access.cast<const Project>(upper->child())) {
            const auto lower_view = lower->project_list();
            const NamedList lower_fields(lower_view.begin(), lower_view.end());
            if (can_collapse_expressions(expressions(upper_fields), lower_fields, always_inline))
                return copy_project(*lower, build_cleaned_project_list(upper_fields, lower_fields));
        }
        if (const auto aggregate = access.cast<const Aggregate>(upper->child())) {
            const auto aggregate_view = aggregate->aggregate_expressions();
            const NamedList aggregate_fields(aggregate_view.begin(), aggregate_view.end());
            if (can_collapse_expressions(expressions(upper_fields), aggregate_fields, always_inline) &&
                std::none_of(upper_fields.begin(), upper_fields.end(), [](const auto &e) { return SubqueryExpression<LogicalPlan>::has_correlated_subquery(*e); }))
                return NodeFactory<Aggregate>::make(access, aggregate->grouping_expressions(),
                    build_cleaned_project_list(upper_fields, aggregate_fields), aggregate->child(), aggregate->hint());
        }
        const auto collapse_below = [&](const Ptr &wrapper) -> std::optional<Ptr> {
            if (wrapper->children().size() != 1) return {};
            const auto lower = access.cast<const Project>(wrapper->children()[0]);
            if (!lower) return {};
            const auto lower_view = lower->project_list();
            const NamedList lower_fields(lower_view.begin(), lower_view.end());
            if (!is_renaming(upper_fields, lower_fields)) return {};
            return wrapper->with_new_children({copy_project(*lower, build_cleaned_project_list(upper_fields, lower_fields))});
        };
        if (const auto global = access.cast<const GlobalLimit>(upper->child())) {
            if (access.cast<const LocalLimit>(global->child()))
                if (auto collapsed = collapse_below(global->child())) return global->with_new_children({*collapsed});
        }
        if (access.cast<const LocalLimit>(upper->child()) || access.cast<const Repartition>(upper->child()) ||
            access.cast<const Sample>(upper->child())) return collapse_below(upper->child());
        return {};
    });
}
} // namespace lemo::catalyst
