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

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
