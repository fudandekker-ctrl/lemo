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
// Spark 4.0.1 PlanAdaptiveSubqueries.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/plan_adaptive_subqueries.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include <algorithm>

namespace lemo::execution::adaptive {
namespace c = catalyst;
PlanAdaptiveSubqueries::GCArgs PlanAdaptiveSubqueries::prepare(PlanningOwnerAccess &access,
        SubqueryMap plans, QueryExecutionSession::Ptr session) {
    if (!session) throw std::invalid_argument("PlanAdaptiveSubqueries requires its actual query Session");
    StoredMap stored;
    stored.reserve(plans.size());
    for (const auto &entry : plans) {
        if (!entry.second) throw std::invalid_argument("adaptive subquery map contains a null plan");
        stored.emplace_back(entry.first, access.member(entry.second));
    }
    return {{std::move(stored), access.member(session)}};
}
PlanAdaptiveSubqueries::SubqueryMap PlanAdaptiveSubqueries::subquery_map() const {
    auto access = c::CurrentAccess::get();
    SubqueryMap result;
    for (const auto &entry : fields_.get<0>()) result.emplace(entry.first, access.local(entry.second));
    return result;
}
SparkPlan::Ptr PlanAdaptiveSubqueries::subquery(int64_t id) const {
    const auto &plans = fields_.get<0>();
    const auto found = std::lower_bound(plans.begin(), plans.end(), id,
        [](const auto &entry, int64_t key) { return entry.first < key; });
    if (found == plans.end() || found->first != id)
        throw std::out_of_range("adaptive subquery ExprId is absent from the compiled map");
    return c::CurrentAccess::get().local(found->second);
}
SparkPlan::Ptr PlanAdaptiveSubqueries::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PlanAdaptiveSubqueries requires a physical plan");
    auto access = c::CurrentAccess::get();
    const auto owner = session();
    // The source obtains these native collaborators through SparkPlan.session.
    // They adapt value binding/collection, never compile or replace map entries.
    auto active = owner->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("adaptive subquery Session activation unavailable");
    const auto bind_collection = [&](PlanningBorrow<const SubqueryExec> value) {
        if (const auto backend = owner->native_rdd_backend()) value->bind_rdd_backend(backend);
        return value;
    };
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::SCALAR_SUBQUERY) ||
            bits.contains_pattern(c::TreePattern::IN_SUBQUERY) ||
            bits.contains_pattern(c::TreePattern::DYNAMIC_PRUNING_SUBQUERY);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        if (const auto scalar = access.cast<const c::ScalarSubquery>(expression)) {
            const auto id = scalar->expr_id();
            const auto result = bind_collection(SubqueryExec::create_for_scalar_subquery(access,
                "subquery#" + std::to_string(id.id), subquery(id.id)));
            return c::NodeFactory<ScalarSubquery>::make(access, result, id, owner->scalar_subquery_runtime());
        }
        if (const auto in = access.cast<const c::InSubquery>(expression)) {
            const auto values = in->values();
            const auto runtime = owner->in_subquery_runtime();
            c::Expression::Ptr value;
            if (values.size() == 1) value = values[0];
            else {
                c::Expression::Children fields;
                for (size_t i = 0; i < values.size(); ++i) {
                    fields.push_back(c::NodeFactory<c::Literal>::make(access, duckdb::Value("col_" + std::to_string(i))));
                    fields.push_back(values[i]);
                }
                if (!runtime) throw UnsupportedQueryExecutionPath("adaptive IN subquery row binding unavailable");
                const auto row = c::NodeFactory<c::CreateNamedStruct>::make(access, std::move(fields));
                const auto bound = runtime->bind_row_value(row);
                if (!bound || !bound->binding_matches_input() || bound->children().size() != row->children().size())
                    throw std::logic_error("adaptive IN row binder did not preserve its constructor");
                for (size_t i = 0; i < row->children().size(); ++i)
                    if (!bound->children()[i]->fast_equals(*row->children()[i]))
                        throw std::logic_error("adaptive IN row binder changed an input expression");
                value = bound;
            }
            const auto id = in->query()->expr_id();
            const auto result = bind_collection(c::NodeFactory<SubqueryExec>::make(access,
                "subquery#" + std::to_string(id.id), subquery(id.id)));
            return c::NodeFactory<InSubqueryExec>::make(access, value, result, id, runtime, false);
        }
        if (const auto pruning = access.cast<const c::DynamicPruningSubquery>(expression)) {
            const auto id = pruning->expr_id();
            const auto result = c::NodeFactory<SubqueryAdaptiveBroadcastExec>::make(access,
                "dynamicpruning#" + std::to_string(id.id), pruning->broadcast_key_indices(),
                pruning->only_in_broadcast(), pruning->build_plan(), pruning->build_keys(), subquery(id.id));
            const auto in = c::NodeFactory<InSubqueryExec>::make(access, pruning->pruning_key(), result,
                id, owner->in_subquery_runtime());
            return c::NodeFactory<c::DynamicPruningExpression>::make(access, in);
        }
        return {};
    });
}
} // namespace lemo::execution::adaptive
