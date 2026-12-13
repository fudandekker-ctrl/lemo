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
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/update_outer_references.hpp"
#include "lemo/catalyst/analysis/pull_out_nondeterministic.hpp"
#include "lemo/catalyst/analysis/cleanup_aliases.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;std::tuple<>fields;};friend struct NodeFactory<Session>;
    static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access),{}};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{SessionCatalog::Trace(v);fields_.Trace(v);}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
private:PlanningFields<>fields_;
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Plugin>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&args)noexcept:CatalogPlugin(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{CatalogPlugin::Trace(v);fields_.Trace(v);}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
private:PlanningFields<>fields_;
};
class Handler final : public HintErrorHandler {
    struct GCArgs{std::tuple<>fields;};friend struct NodeFactory<Handler>;
    static GCArgs prepare(PlanningOwnerAccess &){return {{}};}
public:
    Handler(PlanningOwnerAccess &access,GCArgs &&args)noexcept:HintErrorHandler(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{HintErrorHandler::Trace(v);fields_.Trace(v);}
    void hint_not_recognized(const std::string &,const std::vector<Expression::Ptr> &)const override{throw std::logic_error("unexpected hint execution");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unexpected hint execution");}
    void join_not_found_for_join_hint(const HintInfo &)const override{throw std::logic_error("unexpected hint execution");}
    void join_hint_not_supported(const HintInfo &,const std::string &)const override{throw std::logic_error("unexpected hint execution");}
    void hint_overridden(const HintInfo &)const override{throw std::logic_error("unexpected hint execution");}
private:PlanningFields<>fields_;
};
class Probe final : public Rule<LogicalPlan> {
    struct GCArgs{std::string name;std::tuple<int>fields;};friend struct NodeFactory<Probe>;
    static GCArgs prepare(PlanningOwnerAccess &){return {"BatchAssemblyProbe",{0}};}
public:
    Probe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Rule(access,std::move(args.name)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Rule::Trace(v);fields_.Trace(v);}
    int calls()const{return fields_.get<0>();}
    Ptr apply(const Ptr &plan)const override{++fields_.get<0>();return plan;}
private:mutable PlanningFields<int>fields_;
};
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;LeafLike<Expression>::PreparedChildren children;std::tuple<int64_t> fields;};friend struct lemo::catalyst::NodeFactory<RandomFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,int64_t seed){auto origin=capture_origin();return {std::move(origin),LeafLike<Expression>::prepare_children(access,{}),{seed}};}
public:
    RandomFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{NondeterministicExpression<LeafExpression>::Trace(v);fields_.Trace(v);}
    bool nullable()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::DOUBLE;}
    std::string node_name()const override{return "MetadataRandomFixture";}
    std::string arg_string(int32_t)const override{return std::to_string(seed());}
    std::string code_arguments()const override{return arg_string(0);}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &e)const override{return seed()==static_cast<const RandomFixture &>(e).seed();}
    size_t parameter_hash()const override{return std::hash<int64_t>{}(seed());}
    Ptr copy_with_children(Children)const override{return make<RandomFixture>(seed());}
private:int64_t seed()const{return fields_.get<0>();}PlanningFields<int64_t> fields_;
};
// A scoped post-resolution fixture, not a default Analyzer implementation.
class BatchHost final : public Analyzer {
    struct GCArgs{BaseGCArgs base;std::tuple<cppgc::Member<const Probe>>fields;};friend struct NodeFactory<BatchHost>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager,AnalyzerSettings settings,PlanningBorrow<const Probe> probe){return {prepare_base(access,manager,std::move(settings)),{access.member(probe)}};}
public:
    BatchHost(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);fields_.Trace(v);}
    Batch nondeterministic()const{return nondeterministic_batch();}
    Batch cleanup()const{return cleanup_batch();}
    Batch subqueries()const{return subquery_batch();}
    std::vector<Batch> source_default_batches()const{return Analyzer::batches();}
    std::vector<PlanningBorrow<const Rule<LogicalPlan>>> hint_resolution_rules()const override{auto access=CurrentAccess::get();return {access.local(fields_.get<0>())};}
    void check_analysis0(const Ptr &)const override{throw UnsupportedAnalysisPath("fixture has no full CheckAnalysis");}
protected:
    bool is_view(const std::vector<std::string> &)const override{throw UnsupportedAnalysisPath("fixture has no views");}
    std::vector<Batch> batches()const override{return {nondeterministic_batch(),cleanup_batch()};}
private:PlanningFields<cppgc::Member<const Probe>>fields_;
};
}

static int run_contract() {
    try {
        using namespace lemo::catalyst;
        static_assert(std::is_abstract_v<Analyzer>, "default Analyzer still requires complete analysis checks");
        auto conf = lemo::test::initialize_planner_conf();
        lemo::execution::PlanningHeapHost heap;
        heap.invoke([&](PlanningOwnerAccess &){
        auto manager = make<CatalogManager>(make<Plugin>(),make<Session>(),make<CatalogManagerSettings>());
        conf->set_conf_string("spark.sql.analyzer.maxIterations", "5");
        AnalyzerSettings settings; settings.rule_executor.testing = true;
        settings.hint_error_handler = make<Handler>();
        auto probe = make<Probe>();
        auto host=make<BatchHost>(manager,settings,probe);
        const auto nondeterministic = host->nondeterministic(), cleanup = host->cleanup();
        check(nondeterministic.name == "Nondeterministic" && nondeterministic.strategy.kind == BatchHost::Strategy::Kind::Once &&
              nondeterministic.rules.size()==1 && dynamic_cast<const PullOutNondeterministic *>(nondeterministic.rules[0].operator->()),
              "source Nondeterministic is Once with the actual rule");
        check(cleanup.name == "Cleanup" && cleanup.strategy.kind == BatchHost::Strategy::Kind::FixedPoint &&
              cleanup.strategy.max_iterations==5 && cleanup.strategy.error_on_exceed &&
              cleanup.strategy.max_iterations_setting==std::optional<std::string>("spark.sql.analyzer.maxIterations") &&
              cleanup.rules.size()==1 && dynamic_cast<const CleanupAliases *>(cleanup.rules[0].operator->()),
              "source Cleanup retains fixed point configuration and only CleanupAliases");
        const auto subqueries = host->subqueries();
        check(subqueries.name == "Subquery" && subqueries.strategy.kind == BatchHost::Strategy::Kind::Once &&
            subqueries.rules.size() == 1 && dynamic_cast<const UpdateOuterReferences *>(subqueries.rules[0].operator->()),
            "source Subquery is Once with the actual UpdateOuterReferences rule");
        bool rejected = false;
        try { host->source_default_batches(); }
        catch (const UnsupportedAnalysisPath &e) { rejected = e.feature().find("Analyzer Resolution batch") == 0; }
        check(rejected && probe->calls()==0, "incomplete default chain rejects assembly before executing any early or extension rule");
        auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        auto data = make<LocalRelation>(LogicalPlan::Attributes{a});
        auto random = make<RandomFixture>(33);
        auto inner = make<Alias>(random, "inner");
        auto output = make<Alias>(inner, "output");
        auto input = make<Aggregate>(LogicalPlan::Expressions{random}, Aggregate::AggregateList{output}, data);
        check(input->resolved(), "post-resolution fixture requires resolved input");
        auto tracker=make<QueryPlanningTracker>();
        const auto result = cast<const Aggregate>(host->execute_and_track(input,*tracker));
        const auto projection = result ? cast<const Project>(result->child()) : nullptr;
        check(projection && projection->output().size()==2 && result->grouping_expressions().at(0)->deterministic(),
              "actual nondeterministic batch extracts grouping into a child projection");
        const auto cleaned = cast<const Alias>(result->aggregate_expressions().at(0));
        check(cleaned && cleaned->expr_id()==output->expr_id() && dynamic_cast<const AttributeReference *>(cleaned->child().operator->()),
              "actual cleanup batch removes nested aliases and retains public output identity");
        check(!result->analyzed() && host->execute(result)->fast_equals(*result), "post-resolution batches are stable and do not accept analysis");
        auto alias_input = make<Project>(Project::ProjectList{make<Alias>(make<Alias>(a,"nested"),"top")},data);
        bool exhausted = false;
        auto limited_conf = std::make_shared<lemo::sql::internal::SQLConf>();
        limited_conf->set_conf_string("spark.sql.analyzer.maxIterations", "2");
        lemo::sql::internal::SQLConf::with_existing_conf(limited_conf, [&] {
            try { host->execute(alias_input); }
            catch (const std::runtime_error &e) { exhausted = std::string(e.what()).find("spark.sql.analyzer.maxIterations") != std::string::npos; }
        });
        check(exhausted && !alias_input->analyzed(), "Cleanup does not weaken source maximum-iteration failure");
        const auto recovered = cast<const Project>(host->execute(alias_input));
        const auto recovered_alias = recovered ? cast<const Alias>(recovered->project_list()[0]) : nullptr;
        check(recovered_alias && dynamic_cast<const AttributeReference *>(recovered_alias->child().operator->()) &&
              host->cleanup().strategy.max_iterations == 5 && !recovered->analyzed(),
              "same Analyzer executes cleanup with restored live SQLConf after limited-scope failure");
        });
        std::cout << "Analyzer default assembly and post-resolution batch contracts passed\n";
        return 0;
    } catch (const std::exception &e) { ADD_FAILURE() << e.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystAnalyzerBatches, PostResolutionBatchesAndRecoveredConfiguration) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
