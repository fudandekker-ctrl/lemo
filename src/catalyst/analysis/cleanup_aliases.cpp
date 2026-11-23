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
#include "cspark/catalyst/analysis/cleanup_aliases.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/unpivot.hpp"
#include "cspark/catalyst/plans/logical/object.hpp"
namespace cspark::catalyst {
LogicalPlan::Ptr CleanupAliases::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null alias cleanup plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::ALIAS) || bits.contains_pattern(TreePattern::MULTI_ALIAS);
    }, unknown_rule_id, [&](const Ptr &p) { return apply_locally(p); });
}
std::optional<LogicalPlan::Ptr> CleanupAliases::apply_locally(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null local alias cleanup plan");
    const auto clean_named = [&](const std::vector<LogicalPlan::Named> &expressions) {
        std::vector<LogicalPlan::Named> result;
        for (const auto &expression : expressions) {
            auto named = std::dynamic_pointer_cast<const NamedExpression>(trim_non_top_level_aliases(expression));
            if (!named) throw std::logic_error("alias cleanup lost NamedExpression");
            result.push_back(std::move(named));
        }
        return result;
    };
    const auto clean = [&](const LogicalPlan::Expressions &expressions) {
        LogicalPlan::Expressions result; for (const auto &e : expressions) result.push_back(trim_aliases(e)); return result;
    };
    if (const auto *p = dynamic_cast<const Project *>(plan.get()))
        return std::make_shared<Project>(clean_named(p->project_list()),p->child(),p->projection_options());
    if (const auto *a = dynamic_cast<const Aggregate *>(plan.get()))
        return std::make_shared<Aggregate>(clean(a->grouping_expressions()),clean_named(a->aggregate_expressions()),a->child(),a->hint());
    if (const auto *w = dynamic_cast<const Window *>(plan.get())) {
        SortOrder::Ordering orders;
        for (const auto &order : w->order_spec()) {
            auto cleaned = std::dynamic_pointer_cast<const SortOrder>(trim_aliases(order));
            if (!cleaned) throw std::logic_error("alias cleanup lost SortOrder");
            orders.push_back(std::move(cleaned));
        }
        return std::make_shared<Window>(clean_named(w->window_expressions()),clean(w->partition_spec()),std::move(orders),w->child(),w->hint());
    }
    if (const auto *m = dynamic_cast<const CollectMetrics *>(plan.get()))
        return std::make_shared<CollectMetrics>(m->name(),clean_named(m->metrics()),m->child(),m->dataframe_id());
    if (const auto *u = dynamic_cast<const Unpivot *>(plan.get())) {
        auto ids = u->ids();
        auto values = u->values();
        if (ids) *ids = clean_named(*ids);
        if (values) for (auto &row : *values) row = clean_named(row);
        return std::make_shared<Unpivot>(std::move(ids),std::move(values),u->aliases(),u->variable_column_name(),u->value_column_names(),u->child());
    }
    if (dynamic_cast<const ObjectConsumer *>(plan.get()) || dynamic_cast<const ObjectProducer *>(plan.get()) || dynamic_cast<const AppendColumns *>(plan.get())) return plan;
    return plan->transform_expressions_down_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::ALIAS) || bits.contains_pattern(TreePattern::MULTI_ALIAS);
    }, unknown_rule_id, [](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (const auto *alias = dynamic_cast<const Alias *>(e.get())) return alias->child();
        return {};
    });
}
} // namespace cspark::catalyst
