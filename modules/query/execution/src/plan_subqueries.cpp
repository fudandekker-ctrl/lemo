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
    return plan->transform_all_expressions_with_pruning([](const c::TreePatternBits &bits) {
        return bits.contains_pattern(c::TreePattern::SCALAR_SUBQUERY) ||
            bits.contains_pattern(c::TreePattern::IN_SUBQUERY);
    }, c::unknown_rule_id, [&](const c::Expression::Ptr &expression) -> std::optional<c::Expression::Ptr> {
        if (const auto scalar = access.cast<const c::ScalarSubquery>(expression)) {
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
