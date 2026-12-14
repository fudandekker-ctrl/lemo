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
#include "lemo/catalyst/expressions/pipe_operators.hpp"
#include "lemo/catalyst/analysis/column_resolution_helper.hpp"
#include "lemo/catalyst/analysis/unresolved_data_frame_star.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/analysis/get_column_by_ordinal.hpp"
#include "lemo/catalyst/analysis/get_view_column_by_name_and_ordinal.hpp"
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/catalyst/analysis/analysis_context.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_extract_value.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/lambda_function.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action, const char *message) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error(message);
}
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
class Helper final : public lemo::execution::PlanningHeapObject,public ColumnResolutionHelper {
    struct GCArgs{GCBase base;};friend struct lemo::catalyst::NodeFactory<Helper>;static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,ColumnResolutionSettings settings){return {prepare_base(access,catalog,std::move(settings))};}
public:
    Helper(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),ColumnResolutionHelper(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);ColumnResolutionHelper::Trace(v);}
    using ColumnResolutionHelper::resolve_exprs_and_add_missing_attrs;
    using ColumnResolutionHelper::resolve_outer_ref;
    using ColumnResolutionHelper::resolve_cols_last_resort;
    using ColumnResolutionHelper::resolve_lateral_column_alias;
};
auto attr(std::vector<std::string> parts) { return make_node<UnresolvedAttribute>(std::move(parts)); }
class FailurePlan final : public LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<FailurePlan>;static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{})};}
public:
    FailurePlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)){}
    Attributes output() const override { return {}; }
    Named resolve(const std::vector<std::string> &, const Resolver &) const override { throw std::domain_error("backend failure"); }
    std::string node_name() const override { return "FailurePlan"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return make_node<FailurePlan>(); }
    Ptr copy_with_children(Children) const override { return make_node<FailurePlan>(); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
}

static int run_contract() {
    try {
        lemo::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){
        using namespace lemo::catalyst;
        auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        auto helper=make_node<Helper>(manager,exact_settings());
        auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
        const auto struct_type = duckdb::LogicalType::STRUCT({{"value", duckdb::LogicalType::INTEGER}});
        const auto annotation = TypeAnnotations::struct_type(struct_type, {{"value", duckdb::LogicalType::INTEGER, false, {}, {}}});
        auto s = make_node<AttributeReference>("s", struct_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotation);
        auto leaf = make_node<LocalRelation>(LogicalPlan::Attributes{a,b,s});
        const auto unresolved_a = attr({"a"});
        const TreeNodeTag<int> marker{"column_helper_marker"}; unresolved_a->set_tag_value(marker, 8);
        const auto resolved_a = helper->resolve_expression_by_plan_output(unresolved_a, leaf, true);
        check(resolved_a == a && a->get_tag_value(marker) == std::optional<int>(8), "resolve output without changing ExprId and copy tags");
        auto project = make_node<Project>(Project::ProjectList{a}, leaf);
        check(helper->resolve_expression_by_plan_children(attr({"b"}), project)->fast_equals(*b), "children lookup differs from output");
        const auto absent = attr({"missing"});
        check(helper->resolve_expression_by_plan_output(absent, leaf, true) == absent, "unmatched name stays unresolved");
        const auto nested = helper->resolve_expression_by_plan_output(attr({"s", "value"}), leaf, true);
        auto alias = CurrentAccess::get().cast<const Alias>(nested);
        check(alias && CurrentAccess::get().cast<const GetStructField>(alias->child()) && !alias->nullable(), "top level nested field alias and native annotation");
        const auto zero = make_node<Literal>(duckdb::Value::INTEGER(0));
        auto coalesce = make_node<Coalesce>(Expression::Children{attr({"s", "value"}), zero});
        auto nested_result = helper->resolve_expression_by_plan_output(coalesce, leaf, true);
        check(bool(CurrentAccess::get().cast<const GetStructField>(nested_result->children()[0])), "non top-level alias trimmed");
        const auto extraction = make_node<UnresolvedExtractValue>(attr({"s"}), make_node<Literal>(duckdb::Value("value")));
        check(bool(CurrentAccess::get().cast<const GetStructField>(helper->resolve_expression_by_plan_output(extraction, leaf, true))), "UnresolvedExtractValue binds child first");
        check(bool(CurrentAccess::get().cast<const GetStructField>(helper->resolve_expr_in_assignment(attr({"s", "value"}), project))), "assignment trims extract alias");
        const auto bad = attr({"s", "bad"});
        check(helper->resolve_expression_by_plan_output(bad, leaf) == bad, "probe catches analysis failure and returns original expression");
        rejects<AnalysisException>([&] { helper->resolve_expression_by_plan_output(bad, leaf, true); }, "strict nested field failure propagates");
        auto duplicate = make_node<LocalRelation>(LogicalPlan::Attributes{a, make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER)});
        check(helper->resolve_expression_by_plan_output(unresolved_a, duplicate) == unresolved_a, "probe ambiguity is deferred");
        rejects<AnalysisException>([&] { helper->resolve_expression_by_plan_output(unresolved_a, duplicate, true); }, "strict ambiguity is analysis error");
        rejects<std::domain_error>([&] { helper->resolve_expression_by_plan_output(unresolved_a, make_node<FailurePlan>()); }, "probe must not swallow non-analysis failure");
        auto lambda = make_node<LambdaFunction>(attr({"a"}), LambdaFunction::Arguments{
            make_node<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"})});
        check(helper->resolve_expression_by_plan_output(lambda, leaf, true) == lambda, "unbound lambda skipped top down");
        auto tagged = attr({"a"}); tagged->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
        try { (void)helper->resolve_expression_by_plan_output(tagged, leaf); throw std::runtime_error("Connect plan ID must not silently resolve by name"); }
        catch (const AnalysisException &error) { check(error.condition == "CANNOT_RESOLVE_DATAFRAME_COLUMN", "unknown Connect plan ID retains structured source error"); }
        rejects<UnsupportedAnalysisPath>([&] { helper->resolve_expression_by_plan_output(attr({"CURRENT_DATE"}), leaf); }, "literal functions require native binding");
        const auto current_column = make_node<AttributeReference>("CURRENT_DATE", duckdb::LogicalType::INTEGER);
        check(helper->resolve_expression_by_plan_output(attr({"CURRENT_DATE"}), make_node<LocalRelation>(LogicalPlan::Attributes{current_column})) == current_column,
              "column takes priority over literal function");
        const auto kept = helper->resolve_exprs_and_add_missing_attrs({a}, project);
        check(kept.second == project, "complete references need no rewrite");
        project->set_tag_value(marker, 33);
        const auto [added_exprs, added_plan] = helper->resolve_exprs_and_add_missing_attrs({attr({"b"})}, project);
        const auto expanded = CurrentAccess::get().cast<const Project>(added_plan);
        check(added_exprs.at(0) == b && expanded && expanded->output().size() == 2 && expanded->output().at(1)->expr_id() == b->expr_id() &&
              expanded->get_tag_value(marker) == std::optional<int>(33), "missing field appended with tags, original identity retained");
        auto distinct = make_node<Distinct>(project);
        const auto blocked = helper->resolve_exprs_and_add_missing_attrs({attr({"b"})}, distinct);
        check(!blocked.first.at(0)->resolved() && blocked.second == distinct, "Distinct is a missing-attribute recursion barrier");
        auto qualified = make_node<SubqueryAlias>("q", project);
        const auto alias_blocked = helper->resolve_exprs_and_add_missing_attrs({attr({"b"})}, qualified);
        check(!alias_blocked.first.at(0)->resolved() && alias_blocked.second == qualified, "SubqueryAlias recursion barrier");
        auto aggregate = make_node<Aggregate>(LogicalPlan::Expressions{a}, Aggregate::AggregateList{make_node<Alias>(a,"key")}, leaf);
        auto pipe = make_node<PipeOperator>(project);
        const auto pipe_blocked = helper->resolve_exprs_and_add_missing_attrs({attr({"b"})}, pipe);
        check(pipe_blocked.second == pipe && !pipe_blocked.first.at(0)->resolved(),
            "PipeOperator prevents hidden input attributes from crossing analysis boundary");
        const auto pipe_visible = helper->resolve_exprs_and_add_missing_attrs({attr({"a"})}, pipe);
        check(pipe_visible.second == pipe && pipe_visible.first.at(0)->semantic_equals(*a),
            "PipeOperator still resolves attributes exposed by its own output");
        const auto grouped = helper->resolve_exprs_and_add_missing_attrs({attr({"a"})}, aggregate);
        check(grouped.first.at(0) == a && grouped.second->output().size() == 2, "only grouping missing attrs may be appended to aggregate");
        const auto nongrouped = helper->resolve_exprs_and_add_missing_attrs({attr({"b"})}, aggregate);
        check(!nongrouped.first.at(0)->resolved() && nongrouped.second == aggregate, "non grouping missing attr returns original pair");
        auto list = make_node<AttributeReference>("xs", duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
        auto generator_child = make_node<LocalRelation>(LogicalPlan::Attributes{a,list});
        auto generator = make_node<Generate>(make_node<Explode>(list), std::vector<int32_t>{0}, false,
            std::nullopt, LogicalPlan::Attributes{make_node<AttributeReference>("col", duckdb::LogicalType::INTEGER)}, generator_child);
        const auto generated = helper->resolve_exprs_and_add_missing_attrs({attr({"a"})}, generator);
        check(bool(CurrentAccess::get().cast<const Generate>(generated.second)->unrequired_child_index().empty()), "missing generated child attribute restores required inputs");
        AnalysisContext::with_new_analysis_context([&] {
            const auto inner = make_node<LocalRelation>(LogicalPlan::Attributes{});
            check(helper->resolve_outer_ref(unresolved_a) == unresolved_a, "no outer context leaves input");
            AnalysisContext::with_outer_plan(project, [&] {
                const auto outer = helper->resolve_expression_by_plan_output(attr({"a"}), inner, true, true);
                check(bool(CurrentAccess::get().cast<const OuterReference>(outer)), "last resort resolves outer child reference before variables");
            });
            check(helper->resolve_cols_last_resort(absent) == absent && !helper->lookup_variable({"missing"}), "empty actual variable managers allow unresolved name");
            manager->temp_variable_manager()->create({"v"}, {Identifier::of({"session"},"v"), "1", make_node<Literal>(duckdb::Value::INTEGER(1))}, false);
            rejects<UnsupportedAnalysisPath>([&] { helper->resolve_cols_last_resort(attr({"v"})); }, "populated variable state must not be ignored");
            AnalysisContext::ViewMetadata view;
            view.catalog_and_namespace = {"prod", "ns"};
            view.referred_temp_variable_names = {{"v"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<UnsupportedAnalysisPath>([&] { helper->resolve_cols_last_resort(attr({"v", "field"})); },
                    "view recorded variable prefix must reach the unported variable guard");
                auto unrelated = attr({"unrecorded", "field"});
                check(helper->resolve_cols_last_resort(unrelated) == unrelated, "view unrecorded variable prefixes stay hidden");
            });
            view.referred_temp_variable_names = {{"system", "session", "v"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<UnsupportedAnalysisPath>([&] { helper->resolve_cols_last_resort(attr({"system", "session", "v", "field"})); },
                    "qualified variable candidate excludes nested field before view lookup");
            });
            view.referred_temp_variable_names = {{"system", "session", "v", "field"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                auto invalid_name = attr({"system", "session", "v", "field"});
                check(helper->resolve_cols_last_resort(invalid_name) == invalid_name,
                    "source variables have at most three name parts; full four-part allowlist must not match");
            });
            manager->temp_variable_manager()->clear();
        });
        const auto unknown_lca = attr({"unknown"});
        check(helper->resolve_lateral_column_alias({unknown_lca}).at(0) == unknown_lca, "unknown name remains unresolved without an earlier alias");
        check(helper->resolve_lateral_column_alias({a}).at(0) == a, "resolved LCA list stable");
        });
        std::cout << "ColumnResolutionHelper contracts passed\n";
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(CatalystColumnResolutionHelper, ReferenceResolutionAcrossScopesAndOuterBindings) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(CatalystColumnResolutionHelper, DataFrameCandidatesRespectDepthVisibilityAndUnionBoundary) {
    lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto manager = make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>());
        const auto helper = make_node<Helper>(manager, exact_settings());
        const auto a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        const auto other_a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
        const auto shallow = make_node<LocalRelation>(LogicalPlan::Attributes{a});
        const auto deep_leaf = make_node<LocalRelation>(LogicalPlan::Attributes{other_a});
        for (const LogicalPlan::Ptr &plan : LogicalPlan::Children{shallow, deep_leaf})
            plan->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        const auto deep = make_node<Project>(Project::ProjectList{other_a}, deep_leaf);
        const auto tagged = attr({"a"}); tagged->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        for (const bool reverse : {false, true}) {
            const auto host = make_node<Join>(reverse ? LogicalPlan::Ptr(deep) : LogicalPlan::Ptr(shallow),
                reverse ? LogicalPlan::Ptr(shallow) : LogicalPlan::Ptr(deep), make_node<Inner>());
            const auto selected = helper->try_resolve_column_by_plan_children(tagged, host);
            ASSERT_TRUE(selected);
            EXPECT_TRUE((*selected)->fast_equals(*a));
        }
        const auto ambiguous = make_node<Join>(shallow, deep_leaf, make_node<Inner>());
        try {
            (void)helper->try_resolve_column_by_plan_children(tagged, ambiguous);
            FAIL() << "expected equal-depth DataFrame candidates to be ambiguous";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "AMBIGUOUS_COLUMN_REFERENCE");
            EXPECT_EQ(error.sql_state, "42702");
        }
        const auto failing = make_node<FailurePlan>(); failing->set_tag_value(LogicalPlan::plan_id_tag, int64_t(7));
        const auto failure_host = make_node<Join>(shallow, make_node<Project>(Project::ProjectList{}, failing), make_node<Inner>());
        EXPECT_THROW(helper->try_resolve_column_by_plan_children(tagged, failure_host), std::domain_error);
        const auto hidden = make_node<Project>(Project::ProjectList{}, shallow);
        const auto hidden_host = make_node<Project>(Project::ProjectList{}, hidden);
        EXPECT_FALSE(helper->try_resolve_column_by_plan_children(tagged, hidden_host));
        const auto other = make_node<LocalRelation>(LogicalPlan::Attributes{other_a});
        const auto union_plan = make_node<Union>(shallow, other);
        try {
            (void)helper->resolve_expression_by_plan_output(tagged, union_plan, true);
            FAIL() << "expected column plan-id search to stop at Union";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "CANNOT_RESOLVE_DATAFRAME_COLUMN");
            EXPECT_EQ(error.sql_state, "42704");
        }
        const auto star = make_node<UnresolvedDataFrameStar>(int64_t(7));
        const auto expanded = CurrentAccess::get().cast<const ResolvedStar>(helper->resolve_expression_by_plan_output(star, union_plan, true));
        ASSERT_TRUE(expanded);
        ASSERT_EQ(expanded->expressions().size(), 1U);
        EXPECT_EQ(expanded->expressions()[0], a);
        EXPECT_FALSE(expanded->resolved());
        try {
            (void)helper->resolve_expression_by_plan_output(star, ambiguous, true);
            FAIL() << "expected multiple star plan matches to refuse";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "AMBIGUOUS_COLUMN_REFERENCE");
            EXPECT_EQ(error.sql_state, "42702");
        }
        try {
            (void)helper->resolve_expression_by_plan_output(star, hidden, true);
            FAIL() << "expected invisible star output to refuse";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "CANNOT_RESOLVE_DATAFRAME_COLUMN");
        }
        EXPECT_TRUE(helper->resolve_expression_by_plan_output(tagged, shallow, true)->fast_equals(*a));
        EXPECT_EQ(shallow->output(), LogicalPlan::Attributes({a}));
        EXPECT_EQ(deep_leaf->output(), LogicalPlan::Attributes({other_a}));
    });
}

TEST(CatalystColumnResolutionHelper, SavedViewMarkersSelectActualColumnsAndDistinguishCorruptOrdinals) {
    const auto conf = lemo::test::initialize_planner_conf();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        const auto helper = make_node<Helper>(make_node<CatalogManager>(make_node<Plugin>(), make_node<Session>()), exact_settings());
        const auto first = make_node<AttributeReference>("A", duckdb::LogicalType::INTEGER, false);
        const auto second = make_node<AttributeReference>("a", duckdb::LogicalType::VARCHAR, true);
        const auto data = make_node<LocalRelation>(LogicalPlan::Attributes{first, second});
        const auto ordinal = make_node<GetColumnByOrdinal>(1, duckdb::LogicalType::BIGINT);
        EXPECT_EQ(helper->resolve_expression_by_plan_output(ordinal, data, true), second);
        EXPECT_EQ(ordinal->data_type(), duckdb::LogicalType::BIGINT);
        const auto parent = make_node<Project>(Project::ProjectList{first}, data);
        EXPECT_EQ(helper->resolve_expression_by_plan_children(ordinal, parent), second);
        Origin origin; origin.line = 103;
        for (const int32_t index : {-1, 2}) {
            const auto invalid = CurrentOrigin::with_origin(origin, [&] { return make_node<GetColumnByOrdinal>(index, duckdb::LogicalType::INTEGER); });
            EXPECT_EQ(helper->resolve_expression_by_plan_output(invalid, data), invalid);
            try {
                (void)helper->resolve_expression_by_plan_output(invalid, data, true);
                FAIL() << "expected zero-based ordinal bounds error";
            } catch (const AnalysisException &error) {
                EXPECT_EQ(error.condition, "COLUMN_ORDINAL_OUT_OF_BOUNDS");
                EXPECT_EQ(error.sql_state, "22003");
                EXPECT_EQ(error.parameters.at("ordinal"), std::to_string(index));
                EXPECT_EQ(error.parameters.at("attributesLength"), "2");
                EXPECT_EQ(error.origin.line, 103);
            }
        }
        for (const bool sensitive : {false, true}) {
            conf->set_conf_string("spark.sql.caseSensitive", sensitive ? "true" : "false");
            const auto marker = make_node<GetViewColumnByNameAndOrdinal>("`saved_view`", "a", sensitive ? 0 : 1, sensitive ? 1 : 2);
            EXPECT_EQ(helper->resolve_expression_by_plan_output(marker, data, true), second);
            const auto drift = CurrentOrigin::with_origin(origin, [&] {
                return make_node<GetViewColumnByNameAndOrdinal>("`saved_view`", "a", 0, 3, std::string("CREATE VIEW repair"));
            });
            EXPECT_EQ(helper->resolve_expression_by_plan_output(drift, data), drift);
            try {
                (void)helper->resolve_expression_by_plan_output(drift, data, true);
                FAIL() << "expected saved view candidate count mismatch";
            } catch (const AnalysisException &error) {
                EXPECT_EQ(error.condition, "INCOMPATIBLE_VIEW_SCHEMA_CHANGE");
                EXPECT_EQ(error.sql_state, "51024");
                EXPECT_EQ(error.parameters.at("viewName"), "`saved_view`");
                EXPECT_EQ(error.parameters.at("colName"), "a");
                EXPECT_EQ(error.parameters.at("expectedNum"), "3");
                EXPECT_EQ(error.parameters.at("actualCols"), sensitive ? "[a]" : "[A,a]");
                EXPECT_EQ(error.parameters.at("suggestion"), "CREATE VIEW repair");
                EXPECT_EQ(error.origin.line, 103);
            }
            const int32_t candidates = sensitive ? 1 : 2;
            for (const int32_t bad_index : {-1, candidates}) {
                const auto corrupt = make_node<GetViewColumnByNameAndOrdinal>("v", "a", bad_index, candidates);
                // A malformed marker is an indexed-access failure, even in probe mode.
                EXPECT_THROW(helper->resolve_expression_by_plan_output(corrupt, data), std::out_of_range);
            }
            EXPECT_EQ(helper->resolve_expression_by_plan_output(marker, data, true), second);
        }
        conf->set_conf_string("spark.sql.caseSensitive", "false");
        EXPECT_EQ(data->output(), LogicalPlan::Attributes({first, second}));
        EXPECT_FALSE(ordinal->resolved());
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
