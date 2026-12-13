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
#include "lemo/catalyst/optimizer/convert_to_local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
namespace {
std::optional<LogicalPlan::Ptr> converted(LogicalPlan::Attributes output, PlanningBorrow<const LocalRelationData> data,
        bool streaming, PlanningBorrow<const SparkDataStream> stream, bool materialize_nonempty_zero_column_relations) {
    if (!data) throw std::logic_error("native LocalRelation evaluator returned no data snapshot");
    if (!materialize_nonempty_zero_column_relations && output.empty() && data->row_count() > 0) return {};
    return [&] { auto access = CurrentAccess::get(); return NodeFactory<LocalRelation>::make(access, std::move(output), std::move(data), streaming, std::move(stream)); }();
}
}

bool ConvertToLocalRelation::has_unevaluable_expr(const Expression::Ptr &expression) {
    return expression->exists([](const Expression::Ptr &e) {
        return dynamic_cast<const detail::UnevaluableMarker *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
    });
}
LogicalPlan::Ptr ConvertToLocalRelation::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ConvertToLocalRelation plan");
    return plan->transform_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::LOCAL_RELATION);
    }, rule_id(), [&](const Ptr &p) -> std::optional<Ptr> {
        if (const auto project = CurrentAccess::get().cast<const Project>(p)) {
            const auto local = CurrentAccess::get().cast<const LocalRelation>(project->child());
            if (local && std::none_of(project->project_list().begin(), project->project_list().end(), has_unevaluable_expr)) {
                // Projection preserves the input row bag. If the materialized
                // leaf family cannot carry nonempty zero-field rows, retain
                // this legal Project over the original supported source.
                if (!materialize_nonempty_zero_column_relations() && project->output().empty() &&
                        local->data() && local->data()->row_count() > 0) return {};
                auto data=evaluator()->try_project(*project,*local);
                if(!data)return {};
                return converted(project->output(), std::move(data), local->is_streaming(),
                    local->get_stream(), materialize_nonempty_zero_column_relations());
            }
        }
        if (const auto global = CurrentAccess::get().cast<const GlobalLimit>(p)) {
            if (const auto matched = Limit::unapply(*global)) {
                const auto limit = CurrentAccess::get().cast<const Literal>(matched->first);
                const auto local = CurrentAccess::get().cast<const LocalRelation>(matched->second);
                if (limit && local && limit->data_type() == duckdb::LogicalType::INTEGER && !limit->value().IsNull())
                    return converted(local->output(), evaluator()->limit(*local, limit->value().GetValue<int32_t>()),
                        local->is_streaming(), local->get_stream(), materialize_nonempty_zero_column_relations());
            }
        }
        if (const auto filter = CurrentAccess::get().cast<const Filter>(p)) {
            const auto local = CurrentAccess::get().cast<const LocalRelation>(filter->child());
            if (local && !has_unevaluable_expr(filter->condition()))
                return converted(local->output(), evaluator()->filter(*filter, *local), local->is_streaming(),
                    local->get_stream(), materialize_nonempty_zero_column_relations());
        }
        return {};
    });
}
} // namespace lemo::catalyst
