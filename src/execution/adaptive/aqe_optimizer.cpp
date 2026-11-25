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

#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/catalyst/analysis/update_attribute_nullability.hpp"
#include "lemo/catalyst/optimizer/optimize_one_row_plan.hpp"
#include "lemo/configuration/config_helpers.hpp"
#include <algorithm>
namespace lemo::execution::adaptive {
namespace c = catalyst;
AQEOptimizer::GCArgs AQEOptimizer::prepare(PlanningOwnerAccess &access, c::NativeSQLConfLease conf,
        AQEOptimizerInputs inputs, std::vector<Batch::RulePtr> extensions) {
    // Spark's defaultBatches is a val: capture the iteration budget at construction.
    const auto fixed = fixed_point(conf.get()->optimizer_max_iterations(), false, "spark.sql.optimizer.maxIterations");
    std::vector<Batch> defaults{
        {"Propagate Empty Relations", fixed, {
            c::NodeFactory<AQEPropagateEmptyRelation>::make(access, inputs.all_null_keys,
                inputs.optimize_null_aware_anti_join, inputs.cast, inputs.alias_projection),
            c::NodeFactory<c::ConvertToLocalRelation>::make(access, inputs.local_relations),
            c::NodeFactory<c::UpdateAttributeNullability>::make(access)}},
        {"Dynamic Join Selection", once, {c::NodeFactory<DynamicJoinSelection>::make(access, inputs.default_literals)}},
        {"Eliminate Limits", fixed, {c::NodeFactory<c::EliminateLimits>::make(access, inputs.limits)}},
        {"Optimize One Row Plan", fixed, {c::NodeFactory<c::OptimizeOneRowPlan>::make(access)}},
        {"User Provided Runtime Optimizers", fixed, std::move(extensions)}};
    StoredBatches stored;
    for (const auto &batch : defaults) stored.push_back(batch.store(access));
    return {{c::qualify_native(std::move(conf)), std::move(stored),
        c::FieldCodec<c::ExprUtils::GroupingTypeCheck>::store(access, std::move(inputs.grouping_type_check)),
        c::FieldCodec<decltype(inputs.log_sink)>::store(access, std::move(inputs.log_sink))}};
}
AQEOptimizer::Ptr AQEOptimizer::execute(const Ptr &plan) const {
    // Native callers may enter without Session's ambient SQLConf. Rules and the
    // executor must still see the exact supplied configuration identity.
    sql::internal::SQLConf::ExistingScope scope(configuration().get());
    return RuleExecutor::execute(plan);
}
void AQEOptimizer::log_info(const std::string &message) const {
    auto access = c::CurrentAccess::get();
    const auto sink = c::FieldRead<Log>::read(access, fields_.get<3>());
    if (sink) sink(c::PlanChangeLogLevel::Info, message);
}
std::vector<AQEOptimizer::Batch> AQEOptimizer::batches() const {
    const auto configured = configuration().get()->adaptive_optimizer_excluded_rules();
    const auto excluded = configured ? internal::config::ConfigHelpers::string_to_seq(*configured) : std::vector<std::string>{};
    auto access = c::CurrentAccess::get();
    std::vector<Batch> result;
    for (const auto &stored : fields_.get<1>()) {
        auto batch = Batch::load(access, stored);
        const auto original_size = batch.rules.size();
        batch.rules.erase(std::remove_if(batch.rules.begin(), batch.rules.end(), [&](const Batch::RulePtr &rule) {
            const bool exclude = std::find(excluded.begin(), excluded.end(), rule->rule_name()) != excluded.end();
            if (exclude) log_info("Optimization rule '" + rule->rule_name() + "' is excluded from the optimizer.");
            return exclude;
        }), batch.rules.end());
        // An originally empty extension batch is retained, just as in Spark.
        if (batch.rules.size() == original_size || !batch.rules.empty()) result.push_back(std::move(batch));
        else log_info("Optimization batch '" + batch.name + "' is excluded from the optimizer as all enclosed rules have been excluded.");
    }
    return result;
}
c::RuleExecutorSettings AQEOptimizer::settings() const {
    auto access = c::CurrentAccess::get();
    const auto sink = c::FieldRead<Log>::read(access, fields_.get<3>());
    // The std::function facade is lexical to execute; graph captures remain in
    // the stored managed closure and are never retained in native backing.
    return c::rule_executor_settings_from_sql_conf(configuration().get(),
        sink ? std::function<void(c::PlanChangeLogLevel, const std::string &)>(
            [sink](c::PlanChangeLogLevel level, const std::string &message) { sink(level, message); }) : nullptr);
}
std::optional<std::string> AQEOptimizer::validate_plan_changes(const Ptr &previous, const Ptr &current) const {
    auto access = c::CurrentAccess::get();
    return c::LogicalPlanIntegrity::validate_optimized_plan(previous, current, false,
        c::FieldRead<Grouping>::read(access, fields_.get<2>()));
}
std::optional<std::string> AQEOptimizer::validate_plan_changes_lightweight(const Ptr &previous, const Ptr &current) const {
    auto access = c::CurrentAccess::get();
    return c::LogicalPlanIntegrity::validate_optimized_plan(previous, current, true,
        c::FieldRead<Grouping>::read(access, fields_.get<2>()));
}
} // namespace lemo::execution::adaptive
