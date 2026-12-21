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
#include "lemo/execution/plan_subqueries.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <unordered_map>
namespace lemo::execution {
namespace c = catalyst;
SparkPlan::Ptr PlanSubqueries::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("PlanSubqueries requires a physical plan");
    auto access = c::CurrentAccess::get();
    const auto session = access.local(session_);
    // SparkPlan.session is ambient in the source. The C++ owner retains and
    // activates the actual query Session rather than copying its settings.
    auto active = session->activate_query();
    if (!active) throw UnsupportedQueryExecutionPath("PlanSubqueries Session activation unavailable");
    const auto bind_collection = [&](PlanningBorrow<const SubqueryExec> subquery) {
        if (const auto backend = session->native_rdd_backend()) subquery->bind_rdd_backend(backend);
        return subquery;
    };
    std::unordered_map<const c::Expression *, c::Expression::Ptr> merged;
    const auto *planner = dynamic_cast<const ScalarAggregatePlanner *>(&*session);
    // Prepared AQE maps scalar consumers above a terminal shuffle to
    // single-column plans. Keep those inputs intact for adaptive planning.
    if (planner && plan->tree_pattern_bits().contains_pattern(c::TreePattern::SCALAR_SUBQUERY) &&
            !plan->exists([&](const Ptr &node) { return bool(access.cast<const exchange::Exchange>(node)); })) {
        const auto options = session->native_batch_preparation_options();
        const auto runtime = session->scalar_subquery_runtime();
        const auto conf = session->sql_conf();
        if (options && options->subquery_reuse && conf->subquery_reuse_enabled() &&
                conf->optimizer_excluded_rules().value_or("").find("MergeScalarSubqueries") == std::string::npos &&
                runtime && dynamic_cast<const MergedScalarRuntime *>(&*runtime)) {
            plan->foreach([&](const Ptr &node) {
                std::vector<PlanningBorrow<const c::ScalarSubquery>> scalars;
                c::LogicalPlan::Children inputs;
                bool eligible = true;
                for (const auto &expression : node->expressions()) {
                    if (!expression->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION)) continue;
                    expression->foreach([&](const c::Expression::Ptr &item) {
                        if (!dynamic_cast<const c::PlanExpressionNode *>(&*item)) return;
                        const auto scalar = access.cast<const c::ScalarSubquery>(item);
                        if (!scalar || scalar->is_correlated() || scalar->hint() || !scalar->join_cond().empty() ||
                                scalar->may_have_count_bug().value_or(false) || !scalar->deterministic() ||
                                merged.count(&*item)) {
                            eligible = false;
                            return;
                        }
                        scalars.push_back(scalar);
                        inputs.push_back(scalar->plan());
                    });
                }
                if (!eligible || inputs.size() < 2) return;
                for (const auto &group : planner->merge_scalar_aggregates(inputs)) {
                    const auto executed = QueryExecution::prepare_executed_plan(session, group.plan);
                    // Only the actual planner can certify the native implementation.
                    const auto hash = access.cast<const aggregate::HashAggregateExec>(executed);
                    if (!hash || hash->is_streaming() || !hash->grouping_expressions().empty()) continue;
                    const auto output = executed->output();
                    if (output.size() != group.members.size()) throw std::logic_error("merged scalar width changed");
                    const auto producer = bind_collection(SubqueryExec::create_for_scalar_subquery(access,
                        "scalar-subquery#" + std::to_string(scalars.at(group.members.front())->expr_id().id), executed));
                    for (size_t i = 0; i < output.size(); ++i) {
                        const auto scalar = scalars.at(group.members[i]);
                        if (!output[i]->fast_equals(*scalar->plan()->output().front()))
                            throw std::logic_error("merged scalar output identity changed");
                        merged.emplace(&*scalar, c::NodeFactory<ScalarSubquery>::make(access, producer, scalar->expr_id(),
                            runtime, std::optional<MergedScalarColumn>(MergedScalarColumn(i))));
                    }
                }
            });
        }
    }
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::SCALAR_SUBQUERY) ||
            bits.contains_pattern(c::TreePattern::IN_SUBQUERY);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        if (const auto scalar = access.cast<const c::ScalarSubquery>(expression)) {
            if (const auto it = merged.find(&*scalar); it != merged.end()) return it->second;
            const auto executed = QueryExecution::prepare_executed_plan(session, scalar->plan());
            const auto subquery = bind_collection(SubqueryExec::create_for_scalar_subquery(access,
                "scalar-subquery#" + std::to_string(scalar->expr_id().id), executed));
            return c::NodeFactory<ScalarSubquery>::make(access, subquery, scalar->expr_id(), session->scalar_subquery_runtime());
        }
        if (const auto in = access.cast<const c::InSubquery>(expression)) {
            const auto values = in->values();
            c::Expression::Ptr child;
            const auto runtime = session->in_subquery_runtime();
            if (values.size() == 1) child = values[0];
            else {
                c::Expression::Children fields;
                for (size_t i = 0; i < values.size(); ++i) {
                    fields.push_back(c::NodeFactory<c::Literal>::make(access, duckdb::Value("col_" + std::to_string(i))));
                    fields.push_back(values[i]);
                }
                const auto row = c::NodeFactory<c::CreateNamedStruct>::make(access, std::move(fields));
                if (!runtime) throw UnsupportedQueryExecutionPath("native IN subquery row binding unavailable");
                const auto bound = runtime->bind_row_value(row);
                if (!bound || !bound->binding_matches_input() || bound->children().size() != row->children().size())
                    throw std::logic_error("IN subquery native row binder returned no exact bound constructor");
                for (size_t i = 0; i < row->children().size(); ++i)
                    if (!bound->children()[i]->fast_equals(*row->children()[i]))
                        throw std::logic_error("IN subquery native row binder changed an actual input expression");
                child = bound;
            }
            const auto query = in->query();
            const auto executed = QueryExecution::prepare_executed_plan(session, query->plan());
            const auto subquery = bind_collection(c::NodeFactory<SubqueryExec>::make(access,
                "subquery#" + std::to_string(query->expr_id().id), executed));
            return c::NodeFactory<InSubqueryExec>::make(access, child, subquery, query->expr_id(), runtime, false);
        }
        return {};
    });
}
} // namespace lemo::execution
