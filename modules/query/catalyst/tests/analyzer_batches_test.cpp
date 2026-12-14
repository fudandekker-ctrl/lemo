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
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/analysis/in_type_coercion.hpp"
#include "lemo/catalyst/analysis/conditional_type_coercion.hpp"
#include "lemo/catalyst/analysis/function_argument_type_coercion.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include <iostream>
#include <optional>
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

TEST(CatalystAnalyzerBatches, CleanupAliasesPreservesMetricsAndUnpivotNamedOutputs) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto source = make<OneRowRelation>();
        const auto literal = make<Literal>(d::Value::INTEGER(7));
        const auto inner = make<Alias>(literal, "inner");
        const auto metric = make<Alias>(inner, "public_metric");
        const auto rule = make<CleanupAliases>();
        const auto metrics = make<CollectMetrics>("observation", CollectMetrics::Metrics{metric}, source, 123);
        const auto cleaned_metrics = cast<const CollectMetrics>(*rule->apply_locally(metrics));
        ASSERT_TRUE(cleaned_metrics);
        EXPECT_EQ(cleaned_metrics->name(), "observation");
        EXPECT_EQ(cleaned_metrics->dataframe_id(), 123);
        EXPECT_EQ(cleaned_metrics->child(), source);
        const auto output = cast<const Alias>(cleaned_metrics->metrics()[0]);
        ASSERT_TRUE(output);
        EXPECT_EQ(output->expr_id(), metric->expr_id());
        EXPECT_EQ(output->name(), metric->name());
        EXPECT_EQ(output->child(), literal);
        EXPECT_EQ(metric->child(), inner);
        const auto id = make<Alias>(inner, "id");
        const auto value = make<Alias>(inner, "value");
        const auto unpivot = make<Unpivot>(Unpivot::NamedList{id}, Unpivot::Values{{value}},
            Unpivot::Aliases{std::optional<std::string>{"source_label"}}, "variable",
            std::vector<std::string>{"result"}, source);
        const auto cleaned_unpivot = cast<const Unpivot>(*rule->apply_locally(unpivot));
        ASSERT_TRUE(cleaned_unpivot);
        EXPECT_EQ(cleaned_unpivot->child(), source);
        EXPECT_EQ(cleaned_unpivot->aliases(), unpivot->aliases());
        EXPECT_EQ(cleaned_unpivot->variable_column_name(), "variable");
        EXPECT_EQ(cleaned_unpivot->value_column_names(), unpivot->value_column_names());
        const auto cleaned_id = cast<const Alias>(cleaned_unpivot->ids()->at(0));
        const auto cleaned_value = cast<const Alias>(cleaned_unpivot->values()->at(0).at(0));
        ASSERT_TRUE(cleaned_id);
        ASSERT_TRUE(cleaned_value);
        EXPECT_EQ(cleaned_id->expr_id(), id->expr_id());
        EXPECT_EQ(cleaned_id->name(), id->name());
        EXPECT_EQ(cleaned_id->child(), literal);
        EXPECT_EQ(cleaned_value->expr_id(), value->expr_id());
        EXPECT_EQ(cleaned_value->name(), value->name());
        EXPECT_EQ(cleaned_value->child(), literal);
        EXPECT_EQ(id->child(), inner);
        EXPECT_EQ(value->child(), inner);
    });
}

TEST(CatalystAnalyzerBatches, InCoercionPreservesWidthMismatchForAnalysisWithoutNativeTypeLookup) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto first = make<AttributeReference>("first", d::LogicalType::BIGINT);
        const auto second = make<AttributeReference>("second", d::LogicalType::BIGINT);
        const auto child = make<LocalRelation>(LogicalPlan::Attributes{first, second});
        const auto query = make<ListQuery>(child, LogicalPlan::Expressions{}, ExprId::new_expr_id(), 2);
        const auto helper = make<InTypeCoercion>();
        for (const size_t count : {size_t(1), size_t(3)}) {
            Expression::Children values;
            for (size_t i = 0; i < count; ++i) values.push_back(make<Literal>(d::Value::BIGINT(i)));
            const auto input = make<InSubquery>(values, query, true);
            EXPECT_FALSE(input->resolved());
            EXPECT_EQ(helper->apply(input), input);
            EXPECT_EQ(input->query(), query);
            EXPECT_TRUE(input->legacy_in_subquery_nullability());
            EXPECT_EQ(input->values().to_vector(), values);
            const auto diagnostic = input->check_input_data_types();
            EXPECT_EQ(diagnostic.kind, TypeCheckResult::Kind::DataTypeMismatch);
            EXPECT_EQ(diagnostic.message, "IN_SUBQUERY_LENGTH_MISMATCH");
            EXPECT_EQ(diagnostic.parameters.at("leftLength"), std::to_string(count));
            EXPECT_EQ(diagnostic.parameters.at("rightLength"), "2");
        }
        const auto matching = make<InSubquery>(Expression::Children{
            make<Literal>(d::Value::BIGINT(1)), make<Literal>(d::Value::BIGINT(2))}, query);
        EXPECT_THROW(helper->apply(matching), UnsupportedAnalysisPath);
    });
}

TEST(CatalystAnalyzerBatches, ConditionalTypeCoercionRequiresServicesOnlyForMismatchedValues) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto one = make<Literal>(d::Value::INTEGER(1));
        const auto two = make<Literal>(d::Value::INTEGER(2));
        const auto wide = make<Literal>(d::Value::DOUBLE(2.5));
        const auto predicate = Literal::true_literal();
        const auto if_helper = make<IfTypeCoercion>();
        const auto case_helper = make<CaseWhenTypeCoercion>();
        const auto aligned_if = make<If>(predicate, one, two);
        const auto aligned_case = make<CaseWhen>(CaseWhen::Branches{{predicate, one}}, two);
        EXPECT_EQ(if_helper->apply(aligned_if), aligned_if);
        EXPECT_EQ(case_helper->apply(aligned_case), aligned_case);
        const auto null_predicate = make<Literal>(d::Value());
        const auto null_if = make<If>(null_predicate, one, two);
        const auto typed_if = cast<const If>(if_helper->apply(null_if));
        ASSERT_TRUE(typed_if);
        const auto typed_predicate = cast<const Literal>(typed_if->predicate());
        ASSERT_TRUE(typed_predicate);
        EXPECT_EQ(typed_predicate->data_type(), d::LogicalType::BOOLEAN);
        EXPECT_TRUE(typed_predicate->value().IsNull());
        EXPECT_EQ(typed_if->true_value(), one);
        EXPECT_EQ(typed_if->false_value(), two);
        EXPECT_EQ(null_if->predicate(), null_predicate);
        const auto mismatched_if = make<If>(null_predicate, one, wide);
        const auto mismatched_case = make<CaseWhen>(CaseWhen::Branches{{predicate, one}}, wide);
        EXPECT_THROW(if_helper->apply(mismatched_if), UnsupportedAnalysisPath);
        EXPECT_THROW(case_helper->apply(mismatched_case), UnsupportedAnalysisPath);
        EXPECT_EQ(mismatched_if->predicate(), null_predicate);
        EXPECT_EQ(mismatched_if->true_value(), one);
        EXPECT_EQ(mismatched_if->false_value(), wide);
        EXPECT_EQ(mismatched_case->branches()[0].second, one);
        EXPECT_EQ(mismatched_case->else_value(), wide);
        EXPECT_EQ(if_helper->apply(aligned_if), aligned_if);
        EXPECT_EQ(case_helper->apply(aligned_case), aligned_case);
    });
}

TEST(CatalystAnalyzerBatches, FunctionArgumentCoercionPreservesAlignedInputsWithoutNativeServices) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto one = make<Literal>(d::Value::INTEGER(1));
        const auto two = make<Literal>(d::Value::INTEGER(2));
        const auto wide = make<Literal>(d::Value::DOUBLE(2.5));
        const auto helper = make<FunctionArgumentTypeCoercion>();
        const auto array = make<CreateArray>(Expression::Children{one, two}, true);
        const auto map = make<CreateMap>(Expression::Children{one, one, two, two}, true);
        const auto coalesce = make<Coalesce>(Expression::Children{one, two});
        for (const Expression::Ptr &input : Expression::Children{array, map, coalesce, one})
            EXPECT_EQ(helper->apply(input), input);
        const auto mixed_array = make<CreateArray>(Expression::Children{one, wide}, true);
        const auto mixed_map = make<CreateMap>(Expression::Children{one, one, wide, two}, true);
        const auto mixed_coalesce = make<Coalesce>(Expression::Children{one, wide});
        for (const Expression::Ptr &input : Expression::Children{mixed_array, mixed_map, mixed_coalesce}) {
            const auto children = input->children().to_vector();
            EXPECT_THROW(helper->apply(input), UnsupportedAnalysisPath);
            EXPECT_EQ(input->children().to_vector(), children);
        }
        EXPECT_EQ(helper->apply(array), array);
        EXPECT_EQ(helper->apply(map), map);
        EXPECT_EQ(helper->apply(coalesce), coalesce);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
