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
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/analysis/unresolved_alias.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
class Session final : public SessionCatalog {
public:
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) override {}
    void set_current_database_with_name_check(const std::string &s, const std::function<void(const std::string &)> &f) override { f(s); }
};
class Plugin final : public CatalogPlugin {
public:
    void initialize(std::string, CaseInsensitiveStringMap) override {}
    std::string name() const override { return "spark_catalog"; }
};
class CollationFailure final : public Rule<LogicalPlan> {
public:
    CollationFailure() : Rule("CollationFailureFixture") {}
    Ptr apply(const Ptr &) const override { throw std::domain_error("collation provider failure"); }
};
auto unresolved(const std::string &name) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{name}); }
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        const ColumnResolutionSettings settings{[](const std::string &a, const std::string &b) { return a == b; }, true};
        rejects<std::invalid_argument>([&] { ResolveReferences missing(manager, settings); }, "default enabled collation cannot be silently skipped");
        // Explicit legal SQLConf=false fixture; no claim of native collation execution.
        ResolveReferences rule(manager, settings, {}, false);
        auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto flag = std::make_shared<AttributeReference>("flag", duckdb::LogicalType::BOOLEAN);
        auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b,flag});
        auto project = std::make_shared<Project>(Project::ProjectList{unresolved("a")}, data);
        const auto resolved = std::dynamic_pointer_cast<const Project>(rule.apply(project));
        check(resolved->resolved() && resolved->output()[0]->expr_id() == a->expr_id() && !resolved->analyzed(), "Project basic attributes resolve without analysis certification");
        check(rule.apply(resolved)->fast_equals(*resolved), "Project rule stable at fixed point");
        auto pending = std::make_shared<Project>(Project::ProjectList{unresolved("a")},
            std::make_shared<UnresolvedRelation>(std::vector<std::string>{"t"}));
        check(rule.apply(pending) == pending, "unresolved child waits before reference lookup");
        auto conflicting = std::make_shared<Union>(data, data);
        check(rule.has_conflicting_attrs(conflicting) && rule.apply(conflicting) == conflicting, "inter-child conflicts defer to DeduplicateRelations");
        auto duplicates = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,a});
        auto distinct_ids = std::make_shared<LocalRelation>(LogicalPlan::Attributes{
            std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER),
            std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER)});
        auto union_plan = std::make_shared<Union>(duplicates, distinct_ids);
        check(!rule.has_conflicting_attrs(union_plan), "duplicates inside one child are not inter-child conflicts");
        const auto rewritten_union = std::dynamic_pointer_cast<const Union>(rule.apply(union_plan));
        const auto duplicate_project = std::dynamic_pointer_cast<const Project>(rewritten_union->children()[0]);
        check(duplicate_project && duplicate_project->output()[0]->expr_id() == a->expr_id() &&
              !(duplicate_project->output()[1]->expr_id() == a->expr_id()) && duplicate_project->output()[1]->metadata().contains("__is_duplicate"),
              "Union aliases only later duplicates and marks metadata");
        auto resolved_aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{std::make_shared<Alias>(a, "group")}, Aggregate::AggregateList{a}, data);
        check(resolved_aggregate->resolved(), "Aggregate counterexample is already resolved");
        const auto cleaned_aggregate = std::dynamic_pointer_cast<const Aggregate>(rule.apply(resolved_aggregate));
        check(cleaned_aggregate && cleaned_aggregate->grouping_expressions()[0] == a, "resolved Aggregate delegates grouping alias cleanup");
        auto selected = std::make_shared<Project>(Project::ProjectList{a}, data);
        auto filter = std::make_shared<Filter>(unresolved("flag"), selected);
        const auto filtered = std::dynamic_pointer_cast<const Project>(rule.apply(filter));
        check(filtered && filtered->output().size() == 1 && filtered->output()[0]->expr_id() == a->expr_id(), "Filter restores original output projection");
        const auto new_filter = std::dynamic_pointer_cast<const Filter>(filtered->child());
        check(new_filter && new_filter->condition()->resolved() && new_filter->input_set().contains(*flag), "Filter recovers descendant missing attribute before last resort");
        auto repartition = std::make_shared<RepartitionByExpression>(LogicalPlan::Expressions{unresolved("b")}, selected, 7);
        const auto partitioned = std::dynamic_pointer_cast<const Project>(rule.apply(repartition));
        const auto new_repartition = std::dynamic_pointer_cast<const RepartitionByExpression>(partitioned->child());
        check(new_repartition && new_repartition->num_partitions() == 7 && !new_repartition->opt_advisory_partition_size() &&
              new_repartition->partition_expressions()[0]->resolved() && partitioned->output().size() == 1, "Repartition binds missing field without changing parallelism or output contract");
        auto advisory_input = std::make_shared<RepartitionByExpression>(LogicalPlan::Expressions{unresolved("b")}, selected,
            std::nullopt, 4096, PartitionExpressionOptions{11});
        const auto advisory_project = std::dynamic_pointer_cast<const Project>(rule.apply(advisory_input));
        const auto advisory = std::dynamic_pointer_cast<const RepartitionByExpression>(advisory_project->child());
        check(advisory && !advisory->opt_num_partitions() && advisory->num_partitions() == 11 &&
              advisory->opt_advisory_partition_size() == 4096 && advisory->partition_expressions()[0]->resolved(),
              "Repartition preserves query default count separately from advisory size");
        auto xs = std::make_shared<AttributeReference>("xs", duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
        auto generator_data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{xs});
        auto generator = std::make_shared<Generate>(std::make_shared<Explode>(unresolved("xs")), std::vector<int32_t>{}, false,
            std::nullopt, LogicalPlan::Attributes{std::make_shared<AttributeReference>("col",duckdb::LogicalType::INTEGER)}, generator_data);
        const auto generated = std::dynamic_pointer_cast<const Generate>(rule.apply(generator));
        check(generated->generator()->resolved() && generated->generator()->children()[0]->fast_equals(*xs), "Generate resolves generator against child output only");
        auto star = std::make_shared<ResolvedStar>(ResolvedStar::Expressions{a,b});
        check(!star->resolved() && !star->foldable() && star->children().empty() && star->fast_equals(*star->clone()) &&
              star->hash_code() == star->clone()->hash_code(), "source ResolvedStar remains unevaluable leaf with structural payload");
        rejects<std::logic_error>([&] { star->data_type(); }, "Star unresolved accessors reject");
        auto star_project = std::make_shared<Project>(Project::ProjectList{star}, data);
        const auto expanded = std::dynamic_pointer_cast<const Project>(rule.apply(star_project));
        check(expanded->project_list().size() == 2 && expanded->output()[0]->expr_id() == a->expr_id(), "ResolvedStar expands without computing rows");
        auto count = std::make_shared<UnresolvedFunction>(std::vector<std::string>{"COUNT"}, Expression::Children{star}, false,
            Literal::true_literal(), true, SortOrder::Ordering{}, true);
        const auto expanded_count = std::dynamic_pointer_cast<const UnresolvedFunction>(rule.expand_star_expression(count, data));
        check(expanded_count->name_parts() == std::vector<std::string>{"count"} && expanded_count->arguments().size() == 1 &&
              std::dynamic_pointer_cast<const Literal>(expanded_count->arguments()[0])->value().GetValue<int32_t>() == 1 &&
              expanded_count->is_internal() && expanded_count->ignore_nulls() && expanded_count->filter() == count->filter(), "COUNT ResolvedStar becomes native integer literal and preserves function flags");
        auto distinct_count = std::make_shared<UnresolvedFunction>(std::vector<std::string>{"count"}, Expression::Children{star}, true);
        const auto expanded_distinct = std::dynamic_pointer_cast<const UnresolvedFunction>(rule.expand_star_expression(distinct_count, data));
        check(expanded_distinct->arguments().size() == 2 && expanded_distinct->arguments()[0] == a, "distinct count expands columns rather than count one");
        auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{unresolved("a")}, Aggregate::AggregateList{unresolved("a")}, data);
        check(rule.apply(aggregate)->resolved(), "Aggregate binds group/select through dedicated source resolver");
        auto sort = std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(unresolved("a"), SortDirection::ascending())}, true, data);
        const auto resolved_sort = std::dynamic_pointer_cast<const Sort>(rule.apply(sort));
        check(resolved_sort && resolved_sort->order()[0]->child()->fast_equals(*a), "Sort delegates source reference resolution");
        auto empty_star = std::make_shared<ResolvedStar>(ResolvedStar::Expressions{});
        rejects<UnsupportedAnalysisPath>([&] { rule.apply(std::make_shared<Project>(Project::ProjectList{empty_star}, data)); }, "unported shrinking-star trailing-comma check explicit");
        auto failure = std::make_shared<CollationFailure>();
        auto collation = std::make_shared<CollationRulesRunner>(failure, failure);
        ResolveReferences enabled(manager, settings, collation);
        rejects<std::domain_error>([&] { enabled.apply(project); }, "enabled native collation failures cannot be bypassed");
        std::cout << "ResolveReferences contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
