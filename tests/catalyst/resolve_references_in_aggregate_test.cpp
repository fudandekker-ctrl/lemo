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
#include "cspark/catalyst/analysis/resolve_references_in_aggregate.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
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
// Describes a resolved aggregate only. No kernel or state implementation is supplied.
// Reference resolution must never request execution state from this fixture.
class Function final : public AggregateFunction {
public:
    explicit Function(Children args) : args_(std::move(args)) {}
    const Children &children() const override { return args_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("execution state requested during reference resolution"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children args) const override { return std::make_shared<Function>(std::move(args)); }
private:
    const Children args_;
};
auto attr(const std::string &name) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{name}); }
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        const ColumnResolutionSettings settings{[](const std::string &a, const std::string &b) { return a == b; }, true};
        ResolveReferencesInAggregate helper(manager, settings);
        auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
        const auto native_shape = std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{b}), AggregateMode::Complete, false);
        const auto total = std::make_shared<Alias>(native_shape, "total");
        auto basic = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("a")}, Aggregate::AggregateList{attr("a"),total}, data);
        const auto resolved = helper.apply(basic);
        check(resolved->resolved() && resolved->grouping_expressions()[0] == a && resolved->aggregate_expressions()[0] == a,
              "basic group/select names resolve to child attributes");
        const auto key = std::make_shared<Alias>(a,"key");
        auto alias_group = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("key")}, Aggregate::AggregateList{key,total}, data);
        const auto alias_result = helper.apply(alias_group);
        check(alias_result->grouping_expressions()[0] == a && alias_result->aggregate_expressions()[0] == key,
              "GROUP BY alias resolves after SELECT then trims grouping alias only");
        ResolveReferencesInAggregate alias_disabled(manager, settings, false);
        check(!alias_disabled.apply(alias_group)->grouping_expressions()[0]->resolved(), "GROUP BY alias config false stays unresolved");
        auto shadow = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("a")}, Aggregate::AggregateList{std::make_shared<Alias>(b,"a"),total}, data);
        check(helper.apply(shadow)->grouping_expressions()[0] == a, "child attribute takes priority over SELECT alias");
        auto already_resolved = std::make_shared<Aggregate>(LogicalPlan::Expressions{std::make_shared<Alias>(a,"group")}, Aggregate::AggregateList{a,total}, data);
        check(already_resolved->resolved(), "resolved grouping alias counterexample setup");
        check(helper.apply(already_resolved)->grouping_expressions()[0] == a, "resolved Aggregate still cleans grouping alias");
        const auto literal = std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value::INTEGER(99)), "constant");
        auto all = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("aLl")}, Aggregate::AggregateList{key,literal,total}, data);
        const auto all_result = helper.apply(all);
        check(all_result->grouping_expressions().size() == 2 && all_result->grouping_expressions()[0] == a &&
              IntegerLiteral::unapply(*all_result->grouping_expressions()[1]) == std::optional<int32_t>(2),
              "ALL infers nonaggregates and rewrites integer grouping to one-based expansion index");
        check(helper.apply(all_result)->fast_equals(*all_result), "ALL expansion is stable across reanalysis");
        auto only_aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{total}, data);
        const auto global = helper.apply(only_aggregate);
        check(global->grouping_expressions().empty() && global->resolved(), "successful empty inference becomes global aggregate");
        helper.check_unresolved_group_by_all(global);
        const auto mixed = std::make_shared<Alias>(std::make_shared<Coalesce>(Expression::Children{a,native_shape}), "mixed");
        auto cannot_infer = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{mixed}, data);
        const auto retained_all = helper.apply(cannot_infer);
        check(!retained_all->grouping_expressions()[0]->resolved(), "ALL with outside attribute inside aggregate-containing expression stays unresolved");
        bool failed_inference = false;
        try { helper.check_unresolved_group_by_all(retained_all); }
        catch (const AnalysisException &error) { failed_inference = error.condition == "UNRESOLVED_ALL_IN_GROUP_BY" && error.sql_state == "42803"; }
        check(failed_inference, "failed ALL inference has source error identity");
        auto all_column = std::make_shared<AttributeReference>("ALL", duckdb::LogicalType::INTEGER);
        auto all_data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{all_column,b});
        auto real_all = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{total}, all_data);
        check(helper.apply(real_all)->grouping_expressions()[0] == all_column, "real ALL column is never mistaken for GROUP BY ALL syntax");
        auto alias_all = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("ALL")},
            Aggregate::AggregateList{std::make_shared<Alias>(b,"ALL"),key,total}, data);
        check(helper.apply(alias_all)->grouping_expressions().size() == 1 && helper.apply(alias_all)->grouping_expressions()[0] == b,
              "SELECT alias ALL takes priority over ALL expansion");
        auto pending_total = std::make_shared<Alias>(std::make_shared<UnresolvedFunction>(std::vector<std::string>{"sum"}, Expression::Children{b}, false), "pending");
        auto pending = std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("key")}, Aggregate::AggregateList{key,pending_total}, data);
        const auto deferred = helper.apply(pending);
        check(!deferred->grouping_expressions()[0]->resolved(), "group alias waits until every SELECT expression resolves");
        helper.check_unresolved_group_by_all(std::make_shared<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{pending_total},data));
        auto unresolved_alias = std::make_shared<Alias>(attr("missing"),"pending_group");
        auto unresolved_group = std::make_shared<Aggregate>(LogicalPlan::Expressions{unresolved_alias}, Aggregate::AggregateList{a}, data);
        check(dynamic_cast<const Alias *>(helper.apply(unresolved_group)->grouping_expressions()[0].get()), "unresolved grouping alias is not trimmed prematurely");
        ResolveReferences rule(manager, settings, {}, false);
        const auto integrated = std::dynamic_pointer_cast<const Aggregate>(rule.apply(alias_group));
        check(integrated && integrated->resolved() && integrated->grouping_expressions()[0] == a && !integrated->analyzed(),
              "real parent rule consumes virtual aggregate resolver without certifying analysis");
        std::cout << "ResolveReferencesInAggregate contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
