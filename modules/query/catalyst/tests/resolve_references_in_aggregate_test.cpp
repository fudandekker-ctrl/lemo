#include "gtest_runner.hpp"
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
#include "lemo/catalyst/analysis/resolve_references_in_aggregate.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
ColumnResolutionSettings exact_settings(){auto access=CurrentAccess::get();return {PlanningClosure<bool(const std::string &,const std::string &)>::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}),true};}
// Describes a resolved aggregate only. No kernel or state implementation is supplied.
// Reference resolution must never request execution state from this fixture.
class Function final : public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(args))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return this->member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("execution state requested during reference resolution"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children args) const override { return make_node<Function>(std::move(args)); }
private:
    PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};
auto attr(const std::string &name) { return make_node<UnresolvedAttribute>(std::vector<std::string>{name}); }
}

static int run_contract() {
    try {
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){
        using namespace lemo::catalyst;
        auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        const auto settings=exact_settings();
        auto helper=make_node<ResolveReferencesInAggregate>(manager,settings);
        auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
        auto data = make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
        const auto native_shape = make_node<AggregateExpression>(make_node<Function>(Expression::Children{b}), AggregateMode::Complete, false);
        const auto total = make_node<Alias>(native_shape, "total");
        auto basic = make_node<Aggregate>(LogicalPlan::Expressions{attr("a")}, Aggregate::AggregateList{attr("a"),total}, data);
        const auto resolved = helper->apply(basic);
        check(resolved->resolved() && resolved->grouping_expressions().at(0) == a && resolved->aggregate_expressions().at(0) == a,
              "basic group/select names resolve to child attributes");
        const auto key = make_node<Alias>(a,"key");
        auto alias_group = make_node<Aggregate>(LogicalPlan::Expressions{attr("key")}, Aggregate::AggregateList{key,total}, data);
        const auto alias_result = helper->apply(alias_group);
        check(alias_result->grouping_expressions().at(0) == a && alias_result->aggregate_expressions().at(0) == key,
              "GROUP BY alias resolves after SELECT then trims grouping alias only");
        auto alias_disabled=make_node<ResolveReferencesInAggregate>(manager,settings,false);
        check(!alias_disabled->apply(alias_group)->grouping_expressions().at(0)->resolved(), "GROUP BY alias config false stays unresolved");
        auto shadow = make_node<Aggregate>(LogicalPlan::Expressions{attr("a")}, Aggregate::AggregateList{make_node<Alias>(b,"a"),total}, data);
        check(helper->apply(shadow)->grouping_expressions().at(0) == a, "child attribute takes priority over SELECT alias");
        auto already_resolved = make_node<Aggregate>(LogicalPlan::Expressions{make_node<Alias>(a,"group")}, Aggregate::AggregateList{a,total}, data);
        check(already_resolved->resolved(), "resolved grouping alias counterexample setup");
        check(helper->apply(already_resolved)->grouping_expressions().at(0) == a, "resolved Aggregate still cleans grouping alias");
        const auto literal = make_node<Alias>(make_node<Literal>(duckdb::Value::INTEGER(99)), "constant");
        auto all = make_node<Aggregate>(LogicalPlan::Expressions{attr("aLl")}, Aggregate::AggregateList{key,literal,total}, data);
        const auto all_result = helper->apply(all);
        check(all_result->grouping_expressions().size() == 2 && all_result->grouping_expressions().at(0) == a &&
              IntegerLiteral::unapply(*all_result->grouping_expressions().at(1)) == std::optional<int32_t>(2),
              "ALL infers nonaggregates and rewrites integer grouping to one-based expansion index");
        check(helper->apply(all_result)->fast_equals(*all_result), "ALL expansion is stable across reanalysis");
        auto only_aggregate = make_node<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{total}, data);
        const auto global = helper->apply(only_aggregate);
        check(global->grouping_expressions().empty() && global->resolved(), "successful empty inference becomes global aggregate");
        helper->check_unresolved_group_by_all(global);
        const auto mixed = make_node<Alias>(make_node<Coalesce>(Expression::Children{a,native_shape}), "mixed");
        auto cannot_infer = make_node<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{mixed}, data);
        const auto retained_all = helper->apply(cannot_infer);
        check(!retained_all->grouping_expressions().at(0)->resolved(), "ALL with outside attribute inside aggregate-containing expression stays unresolved");
        bool failed_inference = false;
        try { helper->check_unresolved_group_by_all(retained_all); }
        catch (const AnalysisException &error) { failed_inference = error.condition == "UNRESOLVED_ALL_IN_GROUP_BY" && error.sql_state == "42803"; }
        check(failed_inference, "failed ALL inference has source error identity");
        auto all_column = make_node<AttributeReference>("ALL", duckdb::LogicalType::INTEGER);
        auto all_data = make_node<LocalRelation>(LogicalPlan::Attributes{all_column,b});
        auto real_all = make_node<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{total}, all_data);
        check(helper->apply(real_all)->grouping_expressions().at(0) == all_column, "real ALL column is never mistaken for GROUP BY ALL syntax");
        auto alias_all = make_node<Aggregate>(LogicalPlan::Expressions{attr("ALL")},
            Aggregate::AggregateList{make_node<Alias>(b,"ALL"),key,total}, data);
        check(helper->apply(alias_all)->grouping_expressions().size() == 1 && helper->apply(alias_all)->grouping_expressions().at(0) == b,
              "SELECT alias ALL takes priority over ALL expansion");
        auto pending_total = make_node<Alias>(make_node<UnresolvedFunction>(std::vector<std::string>{"sum"}, Expression::Children{b}, false), "pending");
        auto pending = make_node<Aggregate>(LogicalPlan::Expressions{attr("key")}, Aggregate::AggregateList{key,pending_total}, data);
        const auto deferred = helper->apply(pending);
        check(!deferred->grouping_expressions().at(0)->resolved(), "group alias waits until every SELECT expression resolves");
        helper->check_unresolved_group_by_all(make_node<Aggregate>(LogicalPlan::Expressions{attr("ALL")}, Aggregate::AggregateList{pending_total},data));
        auto unresolved_alias = make_node<Alias>(attr("missing"),"pending_group");
        auto unresolved_group = make_node<Aggregate>(LogicalPlan::Expressions{unresolved_alias}, Aggregate::AggregateList{a}, data);
        check(bool(CurrentAccess::get().cast<const Alias>(helper->apply(unresolved_group)->grouping_expressions().at(0))), "unresolved grouping alias is not trimmed prematurely");
        auto rule=make_node<ResolveReferences>(manager,settings,PlanningBorrow<const CollationRulesRunner>{},false);
        const auto integrated = CurrentAccess::get().cast<const Aggregate>(rule->apply(alias_group));
        check(integrated && integrated->resolved() && integrated->grouping_expressions().at(0) == a && !integrated->analyzed(),
              "real parent rule consumes virtual aggregate resolver without certifying analysis");
        });
        std::cout << "ResolveReferencesInAggregate contracts passed\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystResolveReferencesInAggregate, AggregateScopeAndDeferredBinding) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
