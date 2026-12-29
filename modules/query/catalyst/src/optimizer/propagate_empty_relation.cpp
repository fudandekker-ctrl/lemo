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
#include "lemo/catalyst/optimizer/propagate_empty_relation.hpp"
#include "lemo/catalyst/plans/logical/logical_query_stage.hpp"
#include "lemo/catalyst/plans/logical/object.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/native_integer_series.hpp"
#include <algorithm>
namespace lemo::catalyst {
bool PropagateEmptyRelationBase::is_empty(const Ptr &plan) const {
    const auto local = CurrentAccess::get().cast<const LocalRelation>(plan);
    return local && local->max_rows() == 0;
}
bool PropagateEmptyRelationBase::non_empty(const Ptr &plan) const {
    const auto local = CurrentAccess::get().cast<const LocalRelation>(plan);
    return local && local->max_rows() > 0;
}
LogicalPlan::Ptr PropagateEmptyRelationBase::empty(const Ptr &plan) const {
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, plan->output(), nullptr, plan->is_streaming()); }();
}
Project::ProjectList PropagateEmptyRelationBase::null_value_project_list(const Ptr &plan) const {
    Project::ProjectList expressions;
    auto access = CurrentAccess::get();
    for (const auto &attribute : plan->output()) {
        auto value = cast(NodeFactory<Literal>::make(access, duckdb::Value(duckdb::LogicalType::SQLNULL)),
            attribute->data_type());
        // The native NULL cast carries no nested field metadata. Restore the
        // original field description while the outer join widens nullability.
        if (!same_type_annotations(value->type_annotations(), attribute->type_annotations()))
            value = value->with_target_annotations(attribute->type_annotations());
        expressions.push_back(NodeFactory<Alias>::make(access, std::move(value), attribute->name(),
            attribute->expr_id(), attribute->qualifier(), std::optional<Metadata>(attribute->metadata())));
    }
    return expressions;
}
LogicalPlan::Ptr PropagateEmptyRelationBase::project(Project::ProjectList expressions, const Ptr &child) const {
    auto options = projection(); options.empty_to_null_ordering_compatible = false;
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<Project>::make(access, std::move(expressions), child, options); }();
}
std::optional<LogicalPlan::Ptr> PropagateEmptyRelationBase::common_apply_func(const Ptr &plan) const {
    if (const auto u = CurrentAccess::get().cast<const Union>(plan)) {
        LogicalPlan::Children remaining;
        for (const auto &child : u->children()) if (!is_empty(child)) remaining.push_back(child);
        if (remaining.size() == u->children().size()) return {};
        if (remaining.empty()) return empty(plan);
        Ptr next = remaining.size() == 1 ? remaining.front() :
            [&] { auto access = CurrentAccess::get(); return NodeFactory<Union>::make(access, std::move(remaining), false, false, u->options()); }();
        const auto before = u->output(), after = next->output();
        // An empty branch can still contribute nested annotations to the
        // merged Union schema. Aliasing alone cannot restore a different type.
        const auto width = before.size();
        if (width != after.size()) return {};
        bool same_ids = true;
        for (size_t i = 0; i < width; ++i) {
            if (!after[i]->can_supply_type(*before[i])) return {};
            if (before[i]->expr_id() != after[i]->expr_id()) same_ids = false;
        }
        if (same_ids) return next;
        Project::ProjectList aliases;
        for (size_t i = 0; i < width; ++i) {
            if (before[i]->expr_id() == after[i]->expr_id()) aliases.push_back(after[i]);
            else {
                std::optional<Metadata> metadata;
                if (before[i]->metadata() != after[i]->metadata()) metadata = before[i]->metadata();
                aliases.push_back([&] { auto access = CurrentAccess::get(); return NodeFactory<Alias>::make(access, after[i], before[i]->name(), before[i]->expr_id(),
                    std::vector<std::string>{}, std::move(metadata)); }());
            }
        }
        return project(std::move(aliases), next);
    }
    if (const auto join = CurrentAccess::get().cast<const Join>(plan)) {
        if (join->left()->is_streaming() || join->right()->is_streaming()) return {};
        const bool le = is_empty(join->left()), re = is_empty(join->right());
        const bool false_condition = join->condition() && (*join->condition())->fast_equals(*Literal::false_literal());
        const auto &type = *join->join_type();
        const bool left_outer = dynamic_cast<const LeftOuter *>(&type), right_outer = dynamic_cast<const RightOuter *>(&type);
        const bool full = dynamic_cast<const FullOuter *>(&type), semi = dynamic_cast<const LeftSemi *>(&type);
        const bool anti = dynamic_cast<const LeftAnti *>(&type);
        if (le || re || false_condition) {
            if (dynamic_cast<const InnerLike *>(&type)) return empty(plan);
            if ((left_outer || semi || anti) && le) return empty(plan);
            if (semi && (re || false_condition)) return empty(plan);
            if (anti && (re || false_condition) && can_execute_without_join(join->left())) return join->left();
            if (full && le && re) return empty(plan);
            auto with_right_nulls = [&] {
                auto fields = join->left()->output();
                Project::ProjectList list(fields.begin(), fields.end());
                auto nulls = null_value_project_list(join->right()); list.insert(list.end(), nulls.begin(), nulls.end());
                return project(std::move(list), join->left());
            };
            auto with_left_nulls = [&] {
                auto list = null_value_project_list(join->left()); auto fields = join->right()->output();
                list.insert(list.end(), fields.begin(), fields.end());
                return project(std::move(list), join->right());
            };
            if ((left_outer || full) && re && can_execute_without_join(join->left())) return with_right_nulls();
            if (right_outer && re) return empty(plan);
            if ((right_outer || full) && le && can_execute_without_join(join->right())) return with_left_nulls();
            if (left_outer && false_condition && can_execute_without_join(join->left())) return with_right_nulls();
            if (right_outer && false_condition && can_execute_without_join(join->right())) return with_left_nulls();
        } else {
            if (semi && !join->condition() && non_empty(join->right()) && can_execute_without_join(join->left()))
                return join->left();
            if (anti && !join->condition() && non_empty(join->right())) return empty(plan);
        }
        return plan;
    }
    if (const auto stage = CurrentAccess::get().cast<const LogicalQueryStage>(plan))
        if (is_empty(plan) && !stage->is_direct_stage()) return empty(plan);
    const auto unary = CurrentAccess::get().cast<const UnaryNode>(plan);
    if (!unary || !is_empty(unary->child())) return {};
    if (CurrentAccess::get().cast<const Project>(unary) || CurrentAccess::get().cast<const Filter>(unary) ||
        CurrentAccess::get().cast<const Sort>(unary) || CurrentAccess::get().cast<const Offset>(unary) ||
        CurrentAccess::get().cast<const Sample>(unary) || CurrentAccess::get().cast<const Expand>(unary) || CurrentAccess::get().cast<const Window>(unary) ||
        CurrentAccess::get().cast<const RebalancePartitions>(unary)) return empty(plan);
    if ((CurrentAccess::get().cast<const GlobalLimit>(unary) || CurrentAccess::get().cast<const LocalLimit>(unary)) && !plan->is_streaming())
        return empty(plan);
    if (CurrentAccess::get().cast<const RepartitionOperation>(unary)) {
        if (!plan->get_tag_value(root_repartition)) return empty(plan);
        plan->unset_tag_value(root_repartition);
        return plan;
    }
    if (const auto aggregate = CurrentAccess::get().cast<const Aggregate>(unary)) {
        if (!aggregate->grouping_expressions().empty() && !plan->is_streaming()) return empty(plan);
    }
    if (const auto generate = CurrentAccess::get().cast<const Generate>(unary)) {
        if (CurrentAccess::get().cast<const Explode>(generate->generator())) return empty(plan);
        const auto series = CurrentAccess::get().cast<const NativeIntegerSeriesGenerator>(generate->generator());
        if (series && (series->fixed_zero_step() || series->project_set()) && !generate->outer()) return empty(plan);
    }
    return plan;
}
bool PropagateEmptyRelationBase::user_specified_repartition(const Ptr &plan) const {
    if (CurrentAccess::get().cast<const Repartition>(plan)) return true;
    if (const auto r = CurrentAccess::get().cast<const RepartitionByExpression>(plan))
        return r->opt_num_partitions().has_value() || !r->partition_expressions().empty();
    return false;
}
LogicalPlan::Ptr PropagateEmptyRelationBase::add_tag_for_root_repartition(const Ptr &plan) const {
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::REPARTITION_OPERATION)) return plan;
    if (CurrentAccess::get().cast<const Project>(plan) || CurrentAccess::get().cast<const Filter>(plan) ||
        CurrentAccess::get().cast<const DeserializeToObject>(plan))
        return plan->map_children([&](const Ptr &child) { return add_tag_for_root_repartition(child); });
    if (user_specified_repartition(plan)) plan->set_tag_value(root_repartition, std::monostate{});
    return plan;
}
LogicalPlan::Ptr PropagateEmptyRelationBase::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null empty-relation propagation plan");
    return apply_internal(add_tag_for_root_repartition(plan));
}
LogicalPlan::Ptr PropagateEmptyRelation::apply_internal(const Ptr &plan) const {
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LOCAL_RELATION) || bits.contains_pattern(TreePattern::TRUE_OR_FALSE_LITERAL);
    }, rule_id(), [&](const Ptr &node) { return common_apply_func(node); });
}
} // namespace lemo::catalyst
