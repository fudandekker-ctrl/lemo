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
#include "cspark/catalyst/optimizer/collapse_project.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/update_fields.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <unordered_map>

namespace cspark::catalyst {
namespace {
class SimplifyExtractValueExecutor final : public RuleExecutor<LogicalPlan> {
public:
    explicit SimplifyExtractValueExecutor(const CollapseProjectOptions &options) : options_(options) {}
protected:
    std::string name() const override { return "org.apache.spark.sql.catalyst.optimizer.CollapseProject.SimplifyExtractValueExecutor"; }
    std::vector<Batch> batches() const override {
        return {{"SimplifyExtractValueOps", fixed_point(10), {
            [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyExtractValueOps>::make(access, options_.equality, options_.map_keys); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<ConstantFolding>::make(access, options_.constant_evaluator); }(),
            [&] { auto access = CurrentAccess::get(); return NodeFactory<SimplifyConditionals>::make(access, options_.null_safe_equality); }()}}};
    }
private:
    const CollapseProjectOptions &options_;
};
struct StructuralAttributeHash { size_t operator()(const AttributePtr &attribute) const { return attribute->hash_code(); } };
struct StructuralAttributeEquals { bool operator()(const AttributePtr &a, const AttributePtr &b) const { return a->fast_equals(*b); } };
Expression::Children expressions(const CollapseProject::NamedList &list) { return {list.begin(), list.end()}; }
AttributePtr extract_only_ref(Expression::Ptr expression) {
    while (true) {
        if (const auto *alias = dynamic_cast<const Alias *>(expression.get())) expression = alias->child();
        else if (dynamic_cast<const ExtractValue *>(expression.get())) expression = expression->children().at(0);
        else return std::dynamic_pointer_cast<const Attribute>(expression);
    }
}
std::shared_ptr<const Project> copy_project(const Project &lower, CollapseProject::NamedList list) {
    auto options = lower.projection_options();
    options.empty_to_null_ordering_compatible = false;
    return std::make_shared<Project>(std::move(list), lower.child(), options);
}
}
bool CollapseProject::is_cheap(const Expression::Ptr &expression) {
    if (dynamic_cast<const Attribute *>(expression.get()) || dynamic_cast<const OuterReference *>(expression.get())) return true;
    if (expression->foldable()) return true;
    // Spark's PythonUDF/ExtractPythonUDFs exception does not describe native
    // DuckDB calls. Nonfoldable native calls are conservatively non-cheap.
    if (dynamic_cast<const Alias *>(expression.get()) || dynamic_cast<const ExtractValue *>(expression.get()))
        return std::all_of(expression->children().begin(), expression->children().end(), is_cheap);
    return false;
}
Expression::Ptr CollapseProject::simplify_extract_values(const Expression::Ptr &expression) const {
    auto fake = std::make_shared<Project>(NamedList{std::make_shared<Alias>(expression, "fake")},
        std::make_shared<LocalRelation>(LogicalPlan::Attributes{}));
    const auto optimized = std::dynamic_pointer_cast<const Project>(SimplifyExtractValueExecutor(options_).execute(fake));
    return std::dynamic_pointer_cast<const Alias>(optimized->project_list().at(0))->child();
}
bool CollapseProject::find_noncheap_accesses(const Expression::Ptr &consumer, const AttributePtr &ref,
    const Expression::Ptr &producer, bool &noncheap_seen) const {
    const auto visit = [&] { const bool previous = noncheap_seen; noncheap_seen = true; return previous; };
    if (const auto *attribute = dynamic_cast<const Attribute *>(consumer.get()))
        if (attribute->semantic_equals(*ref)) return visit();
    if (const auto attribute = extract_only_ref(consumer); attribute && attribute->semantic_equals(*ref)) {
        const auto inlined = consumer->transform_up([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
            if (const auto *attribute_node = dynamic_cast<const Attribute *>(node.get()))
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
            if (auto reference = std::dynamic_pointer_cast<const Attribute>(node)) {
                ++counts[reference];
            }
        });
    }
    for (const auto &entry : counts) {
        const auto &reference = entry.first;
        const auto producer = producers.get_or_else(*reference, [&]() -> Expression::Ptr { return reference; });
        if (!producer->deterministic()) return false;
        if (entry.second == 1 || always_inline) continue;
        const auto trimmed = trim_aliases(producer);
        if (dynamic_cast<const CreateNamedStruct *>(trimmed.get()) || dynamic_cast<const UpdateFields *>(trimmed.get()) ||
            dynamic_cast<const CreateMap *>(trimmed.get()) || dynamic_cast<const CreateArray *>(trimmed.get())) {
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
        const auto *alias = dynamic_cast<const Alias *>(upper[i].get());
        const auto *attribute = alias ? dynamic_cast<const Attribute *>(alias->child().get()) : nullptr;
        if (!attribute || !attribute->metadata().empty() || attribute->name() != lower[i]->name()) return false;
    }
    return true;
}
LogicalPlan::Ptr CollapseProject::apply(const Ptr &plan) const { return apply(plan, options_.always_inline); }
LogicalPlan::Ptr CollapseProject::apply(const Ptr &plan, bool always_inline) const {
    if (!plan) throw std::invalid_argument("null project collapse plan");
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::PROJECT); },
        rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *upper = dynamic_cast<const Project *>(node.get());
        if (!upper) return {};
        if (const auto *lower = dynamic_cast<const Project *>(upper->child().get())) {
            if (can_collapse_expressions(expressions(upper->project_list()), lower->project_list(), always_inline))
                return copy_project(*lower, build_cleaned_project_list(upper->project_list(), lower->project_list()));
        }
        if (const auto *aggregate = dynamic_cast<const Aggregate *>(upper->child().get())) {
            if (can_collapse_expressions(expressions(upper->project_list()), aggregate->aggregate_expressions(), always_inline) &&
                std::none_of(upper->project_list().begin(), upper->project_list().end(), [](const auto &e) { return SubqueryExpression<LogicalPlan>::has_correlated_subquery(*e); }))
                return std::make_shared<Aggregate>(aggregate->grouping_expressions(),
                    build_cleaned_project_list(upper->project_list(), aggregate->aggregate_expressions()), aggregate->child(), aggregate->hint());
        }
        const auto collapse_below = [&](const Ptr &wrapper) -> std::optional<Ptr> {
            if (wrapper->children().size() != 1) return {};
            const auto *lower = dynamic_cast<const Project *>(wrapper->children()[0].get());
            if (!lower || !is_renaming(upper->project_list(), lower->project_list())) return {};
            return wrapper->with_new_children({copy_project(*lower, build_cleaned_project_list(upper->project_list(), lower->project_list()))});
        };
        if (const auto *global = dynamic_cast<const GlobalLimit *>(upper->child().get())) {
            if (dynamic_cast<const LocalLimit *>(global->child().get()))
                if (auto collapsed = collapse_below(global->child())) return global->with_new_children({*collapsed});
        }
        if (dynamic_cast<const LocalLimit *>(upper->child().get()) || dynamic_cast<const Repartition *>(upper->child().get()) ||
            dynamic_cast<const Sample *>(upper->child().get())) return collapse_below(upper->child());
        return {};
    });
}
} // namespace cspark::catalyst
