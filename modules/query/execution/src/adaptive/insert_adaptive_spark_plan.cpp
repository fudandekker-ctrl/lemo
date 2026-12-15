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
#include "lemo/execution/adaptive/insert_adaptive_spark_plan.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command/data_writing_command_exec.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/execution/datasources/file_write_support.hpp"
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include <algorithm>

namespace lemo::execution::adaptive {
namespace c = catalyst;
InsertAdaptiveSparkPlan::GCArgs InsertAdaptiveSparkPlan::prepare(PlanningOwnerAccess &access,
        AdaptiveExecutionContext::Ptr context, Factory factory, Log log) {
    if (!context || !factory) throw std::invalid_argument("adaptive insertion requires its context and actual controller factory");
    return {{access.member(context), c::FieldCodec<Factory>::store(access, factory), c::FieldCodec<Log>::store(access, log)}};
}
bool InsertAdaptiveSparkPlan::sanity_check(Ptr plan) { return bool(plan->logical_link()); }
bool InsertAdaptiveSparkPlan::support_adaptive(Ptr plan) const {
    if (!sanity_check(plan) || plan->logical_link()->is_streaming()) return false;
    const auto children = plan->children();
    return std::all_of(children.begin(), children.end(), [&](Ptr child) { return support_adaptive(child); });
}
bool InsertAdaptiveSparkPlan::should_apply_aqe(Ptr plan, bool subquery) const {
    if (context()->session()->sql_conf()->adaptive_force_apply() || subquery) return true;
    auto access = c::CurrentAccess::get();
    return plan->exists([&](Ptr node) {
        if (access.cast<const exchange::Exchange>(node)) return true;
        for (auto distribution : node->required_child_distribution())
            if (!access.cast<const c::UnspecifiedDistribution>(distribution)) return true;
        if (auto scan = access.cast<const columnar::InMemoryTableScanExec>(node))
            if (access.cast<const AdaptiveSparkPlanExec>(scan->relation()->cached_plan())) return true;
        for (auto expression : node->expressions())
            if (expression->exists([&](c::Expression::Ptr value) {
                return bool(access.cast<const c::SubqueryExpression<c::LogicalPlan>>(value));
            })) return true;
        return false;
    });
}
PlanAdaptiveSubqueries::SubqueryMap InsertAdaptiveSparkPlan::build_subquery_map(Ptr plan) const {
    PlanAdaptiveSubqueries::SubqueryMap result;
    if (!plan->tree_pattern_bits().contains_any_pattern({c::TreePattern::SCALAR_SUBQUERY, c::TreePattern::IN_SUBQUERY,
            c::TreePattern::DYNAMIC_PRUNING_SUBQUERY})) return result;
    auto access = c::CurrentAccess::get();
    plan->foreach([&](Ptr node) {
        for (auto expression : node->expressions()) if (expression->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION))
            expression->foreach([&](c::Expression::Ptr value) {
                if (!access.cast<const c::ScalarSubquery>(value) && !access.cast<const c::ListQuery>(value) &&
                        !access.cast<const c::DynamicPruningSubquery>(value)) return;
                auto query = access.cast<const c::SubqueryExpression<c::LogicalPlan>>(value);
                if (!result.count(query->expr_id().id)) {
                    auto compiled = compile_subquery(query->plan());
                    verify_adaptive_plan(compiled, query->plan());
                    result.emplace(query->expr_id().id, compiled);
                }
            });
    });
    return result;
}
SparkPlan::Ptr InsertAdaptiveSparkPlan::compile_subquery(c::LogicalPlan::Ptr plan) const {
    if (!plan) throw std::invalid_argument("adaptive subquery compilation requires a logical plan");
    auto session = context()->session();
    auto active = session->activate_query();
    const auto planner = session->planner();
    if (!planner) throw UnsupportedQueryExecutionPath("adaptive subquery requires its actual planner");
    return apply_internal(QueryExecution::create_spark_plan(*planner, plan->clone()), true);
}
void InsertAdaptiveSparkPlan::verify_adaptive_plan(Ptr plan, c::LogicalPlan::Ptr logical) {
    if (!c::CurrentAccess::get().cast<const AdaptiveSparkPlanExec>(plan))
        throw SubqueryAdaptiveNotSupportedException(logical);
}
InsertAdaptiveSparkPlan::Ptr InsertAdaptiveSparkPlan::apply_internal(Ptr plan, bool subquery) const {
    if (!plan) throw std::invalid_argument("adaptive insertion requires a physical plan");
    auto session = context()->session();
    auto active = session->activate_query();
    const auto conf = session->sql_conf();
    if (!conf->adaptive_execution_enabled()) return plan;
    auto access = c::CurrentAccess::get();
    if (access.cast<const command::ExecutedCommandExec>(plan) || access.cast<const CommandResultExec>(plan)) return plan;
    if (const auto command = access.cast<const datasources::v2::V2CommandExec>(plan)) {
        const auto command_plan = command->spark_plan();
        SparkPlan::Children children;
        for (auto child : command_plan->children()) children.push_back(apply(child));
        return command_plan->with_new_children(std::move(children));
    }
    if (auto writing = access.cast<const command::DataWritingCommandExec>(plan);
            writing && (!access.cast<const datasources::FileWriteCommand>(writing->cmd()) || !conf->planned_write_enabled()))
        return writing->with_new_children({apply(writing->child())});
    if (!should_apply_aqe(plan, subquery) || !support_adaptive(plan)) return plan;
    try {
        auto queries = build_subquery_map(plan);
        auto rule = c::NodeFactory<PlanAdaptiveSubqueries>::make(access, std::move(queries), session);
        Rules preprocessing{rule};
        auto prepared = AdaptiveSparkPlanExec::apply_physical_rules(plan, preprocessing);
        auto factory = c::FieldRead<StoredFactory>::read(access, fields_.get<1>());
        auto wrapped = factory(prepared, context(), preprocessing, subquery);
        if (!wrapped || wrapped->input_plan() != prepared || wrapped->context() != context() ||
                wrapped->is_subquery() != subquery || wrapped->supports_columnar() ||
                wrapped->preprocessing_rules() != preprocessing)
            throw std::logic_error("adaptive controller factory changed its constructor identity");
        return wrapped;
    } catch (const SubqueryAdaptiveNotSupportedException &error) {
        if (auto log = c::FieldRead<StoredLog>::read(access, fields_.get<2>())) log(error.what());
        return plan;
    }
}
} // namespace lemo::execution::adaptive
