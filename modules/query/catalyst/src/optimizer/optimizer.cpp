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
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/optimizer_assembly_trace.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
namespace lemo::catalyst {
Optimizer::BaseGCArgs Optimizer::prepare_base(PlanningOwnerAccess &access,
    PlanningBorrow<const CatalogManager> catalog, OptimizerSettings settings) {
    return {{access.member(catalog), FieldCodec<OptimizerSettings>::store(access, std::move(settings))}};
}

Optimizer::~Optimizer() = default;
Optimizer::Ptr Optimizer::execute(const Ptr &plan) const {
    if (configuration().validate_read_plan)
        configuration().validate_read_plan(plan, OptimizerReadPhase::Before);
    const auto result = RuleExecutor<LogicalPlan>::execute(plan);
    if (configuration().validate_read_plan)
        configuration().validate_read_plan(result, OptimizerReadPhase::After);
    return result;
}
std::vector<Optimizer::Batch> Optimizer::flatten_batches(const std::vector<NestedBatch> &nested) {
    std::vector<Batch> result;
    for (const auto &entry : nested) {
        if (const auto *batch = std::get_if<Batch>(&entry)) result.push_back(*batch);
        else { const auto &batches = std::get<std::vector<Batch>>(entry); result.insert(result.end(), batches.begin(), batches.end()); }
    }
    return result;
}
std::set<std::string> Optimizer::excluded_once_batches() const {
    return {"PartitionPruning", "RewriteSubquery", "Extract Python UDFs", "Infer Filters"};
}
std::optional<std::string> Optimizer::validate_plan_changes(const Ptr &previous, const Ptr &current) const {
    return LogicalPlanIntegrity::validate_optimized_plan(previous, current, false, configuration().grouping_type_check);
}
std::optional<std::string> Optimizer::validate_plan_changes_lightweight(const Ptr &previous, const Ptr &current) const {
    return LogicalPlanIntegrity::validate_optimized_plan(previous, current, true, configuration().grouping_type_check);
}
std::vector<std::string> Optimizer::non_excludable_rules() const {
    const std::string prefix = "org.apache.spark.sql.catalyst.optimizer.";
    return {prefix + "Optimizer$FinishAnalysis", prefix + "RewriteDistinctAggregates",
        prefix + "ReplaceDeduplicateWithAggregate", prefix + "ReplaceIntersectWithSemiJoin",
        prefix + "ReplaceExceptWithFilter", prefix + "ReplaceExceptWithAntiJoin",
        prefix + "RewriteExceptAll", prefix + "RewriteIntersectAll", prefix + "ReplaceDistinctWithAggregate",
        prefix + "PullupCorrelatedPredicates", prefix + "RewriteCorrelatedScalarSubquery",
        prefix + "RewritePredicateSubquery", prefix + "NormalizeFloatingNumbers",
        prefix + "ReplaceUpdateFieldsExpression", prefix + "RewriteLateralSubquery", prefix + "Optimizer$OptimizeSubqueries"};
}
namespace {
std::vector<std::string> parse_excluded_rules(const std::optional<std::string> &configured) {
    std::vector<std::string> result;
    if (!configured) return result;
    size_t start = 0;
    while (start <= configured->size()) {
        auto end = configured->find(',', start);
        if (end == std::string::npos) end = configured->size();
        size_t first = start, last = end;
        while (first < last && static_cast<unsigned char>((*configured)[first]) <= 0x20) ++first;
        while (last > first && static_cast<unsigned char>((*configured)[last - 1]) <= 0x20) --last;
        if (first != last) result.push_back(configured->substr(first, last - first));
        if (end == configured->size()) break;
        start = end + 1;
    }
    return result;
}
// Batch construction can invoke extension hooks or recursively optimize a
// subquery. Keep the effective exclusion snapshot local to this assembly and
// thread; never retain it in the query object or read a later SQLConf midway.
using AssemblyExclusions = std::pair<const Optimizer *, std::set<std::string>>;
thread_local std::vector<AssemblyExclusions> assembly_exclusions;
class AssemblyExclusionScope {
public:
    AssemblyExclusionScope(const Optimizer *owner, const std::vector<std::string> &rules) {
        assembly_exclusions.emplace_back(owner, std::set<std::string>(rules.begin(), rules.end()));
    }
    AssemblyExclusionScope(const AssemblyExclusionScope &) = delete;
    AssemblyExclusionScope &operator=(const AssemblyExclusionScope &) = delete;
    ~AssemblyExclusionScope() { assembly_exclusions.pop_back(); }
};
}
std::set<std::string> Optimizer::excluded_rules_for_assembly() const {
    for (auto item = assembly_exclusions.rbegin(); item != assembly_exclusions.rend(); ++item)
        if (item->first == this) return item->second;
    const auto configured = parse_excluded_rules(conf()->optimizer_excluded_rules());
    if (configured.empty()) return {};
    const auto protected_rules = non_excludable_rules();
    std::set<std::string> result;
    for (const auto &rule : configured)
        if (std::find(protected_rules.begin(), protected_rules.end(), rule) == protected_rules.end()) result.insert(rule);
    return result;
}
std::vector<Optimizer::Batch> Optimizer::batches() const {
    OptimizerAssemblyTrace assembly_trace;
    // SparkStringUtils.stringToSeq: split comma, trim, drop empty entries.
    std::vector<std::string> excluded;
    for (const auto &rule : parse_excluded_rules(conf()->optimizer_excluded_rules())) {
        const auto protected_rules = non_excludable_rules();
        if (std::find(protected_rules.begin(), protected_rules.end(), rule) != protected_rules.end()) {
            if (configuration().log_sink) configuration().log_sink(PlanChangeLogLevel::Warn,
                "Optimization rule '" + rule + "' was not excluded from the optimizer because this rule is a non-excludable rule.");
        } else excluded.push_back(rule);
    }
    AssemblyExclusionScope scope(this, excluded);
    auto defaults = default_batches();
    if (excluded.empty()) return defaults;
    std::vector<Batch> result;
    for (const auto &batch : defaults) {
        RuleList kept;
        for (const auto &rule : batch.rules) {
            if (!rule) throw std::invalid_argument("null Catalyst rule");
            if (std::find(excluded.begin(), excluded.end(), rule->rule_name()) == excluded.end()) kept.push_back(rule);
            else if (configuration().log_sink) configuration().log_sink(PlanChangeLogLevel::Info,
                "Optimization rule '" + rule->rule_name() + "' is excluded from the optimizer.");
        }
        if (batch.rules == kept) result.push_back(batch);
        else if (!kept.empty()) result.push_back({batch.name, batch.strategy, std::move(kept)});
        else if (configuration().log_sink) configuration().log_sink(PlanChangeLogLevel::Info,
            "Optimization batch '" + batch.name + "' is excluded from the optimizer as all enclosed rules have been excluded.");
    }
    return result;
}
LogicalPlan::Ptr Optimizer::UpdateCTERelationStats::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null UpdateCTERelationStats plan");
    if (dynamic_cast<const Subquery *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || !plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return plan;
    StatsMap stats;
    return update_cte_stats(plan, stats);
}
LogicalPlan::Ptr Optimizer::UpdateCTERelationStats::update_cte_stats(const Ptr &plan, StatsMap &stats) const {
    if (const auto cte = CurrentAccess::get().cast<const WithCTE>(plan)) {
        WithCTE::Definitions definitions;
        for (const auto &definition : cte->cte_defs()) {
            auto updated = CurrentAccess::get().cast<const CTERelationDef>(update_cte_stats(definition, stats));
            stats.insert_or_assign(updated->id(), updated->stats(options()));
            definitions.push_back(std::move(updated));
        }
        return [&] { auto access = CurrentAccess::get(); return NodeFactory<WithCTE>::make(access, update_cte_stats(cte->plan(), stats), std::move(definitions)); }();
    }
    if (const auto ref = CurrentAccess::get().cast<const CTERelationRef>(plan)) {
        const auto found = stats.find(ref->cte_id());
        return found == stats.end() ? plan : ref->with_new_stats(found->second);
    }
    if (!plan->tree_pattern_bits().contains_pattern(TreePattern::CTE)) return plan;
    return plan->map_children([&](const Ptr &child) { return update_cte_stats(child, stats); })
        ->transform_expressions_with_pruning([](const TreePatternBits &bits) { return bits.contains_all_patterns({TreePattern::PLAN_EXPRESSION, TreePattern::CTE}); },
            unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
                if (const auto sub = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e)) return sub->with_new_plan(update_cte_stats(sub->plan(), stats));
                return {};
            });
}
} // namespace lemo::catalyst
