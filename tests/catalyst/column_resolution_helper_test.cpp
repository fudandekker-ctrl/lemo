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
#include "cspark/catalyst/expressions/pipe_operators.hpp"
#include "cspark/catalyst/analysis/column_resolution_helper.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_extract_value.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/lambda_function.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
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
class Helper final : public ColumnResolutionHelper {
public:
    using ColumnResolutionHelper::ColumnResolutionHelper;
    using ColumnResolutionHelper::resolve_exprs_and_add_missing_attrs;
    using ColumnResolutionHelper::resolve_outer_ref;
    using ColumnResolutionHelper::resolve_cols_last_resort;
    using ColumnResolutionHelper::resolve_lateral_column_alias;
};
auto attr(std::vector<std::string> parts) { return std::make_shared<UnresolvedAttribute>(std::move(parts)); }
class FailurePlan final : public LeafNode {
public:
    Attributes output() const override { return {}; }
    Named resolve(const std::vector<std::string> &, const Resolver &) const override { throw std::domain_error("backend failure"); }
    std::string node_name() const override { return "FailurePlan"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override { return std::make_shared<FailurePlan>(); }
    Ptr copy_with_children(Children) const override { return std::make_shared<FailurePlan>(); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
}
int main() {
    try {
        using namespace cspark::catalyst;
        auto manager = std::make_shared<CatalogManager>(std::make_shared<Plugin>(), std::make_shared<Session>());
        Helper helper(manager, {[](const std::string &a, const std::string &b) { return a == b; }, true});
        auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER, false);
        auto b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::INTEGER, true);
        const auto struct_type = duckdb::LogicalType::STRUCT({{"value", duckdb::LogicalType::INTEGER}});
        const auto annotation = TypeAnnotations::struct_type(struct_type, {{"value", duckdb::LogicalType::INTEGER, false, {}, {}}});
        auto s = std::make_shared<AttributeReference>("s", struct_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotation);
        auto leaf = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b,s});
        const auto unresolved_a = attr({"a"});
        const TreeNodeTag<int> marker{"column_helper_marker"}; unresolved_a->set_tag_value(marker, 8);
        const auto resolved_a = helper.resolve_expression_by_plan_output(unresolved_a, leaf, true);
        check(resolved_a == a && a->get_tag_value(marker) == std::optional<int>(8), "resolve output without changing ExprId and copy tags");
        auto project = std::make_shared<Project>(Project::ProjectList{a}, leaf);
        check(helper.resolve_expression_by_plan_children(attr({"b"}), project)->fast_equals(*b), "children lookup differs from output");
        const auto absent = attr({"missing"});
        check(helper.resolve_expression_by_plan_output(absent, leaf, true) == absent, "unmatched name stays unresolved");
        const auto nested = helper.resolve_expression_by_plan_output(attr({"s", "value"}), leaf, true);
        auto alias = std::dynamic_pointer_cast<const Alias>(nested);
        check(alias && dynamic_cast<const GetStructField *>(alias->child().get()) && !alias->nullable(), "top level nested field alias and native annotation");
        const auto zero = std::make_shared<Literal>(duckdb::Value::INTEGER(0));
        auto coalesce = std::make_shared<Coalesce>(Expression::Children{attr({"s", "value"}), zero});
        auto nested_result = helper.resolve_expression_by_plan_output(coalesce, leaf, true);
        check(dynamic_cast<const GetStructField *>(nested_result->children()[0].get()), "non top-level alias trimmed");
        const auto extraction = std::make_shared<UnresolvedExtractValue>(attr({"s"}), std::make_shared<Literal>(duckdb::Value("value")));
        check(dynamic_cast<const GetStructField *>(helper.resolve_expression_by_plan_output(extraction, leaf, true).get()), "UnresolvedExtractValue binds child first");
        check(dynamic_cast<const GetStructField *>(helper.resolve_expr_in_assignment(attr({"s", "value"}), project).get()), "assignment trims extract alias");
        const auto bad = attr({"s", "bad"});
        check(helper.resolve_expression_by_plan_output(bad, leaf) == bad, "probe catches analysis failure and returns original expression");
        rejects<AnalysisException>([&] { helper.resolve_expression_by_plan_output(bad, leaf, true); }, "strict nested field failure propagates");
        auto duplicate = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER)});
        check(helper.resolve_expression_by_plan_output(unresolved_a, duplicate) == unresolved_a, "probe ambiguity is deferred");
        rejects<AnalysisException>([&] { helper.resolve_expression_by_plan_output(unresolved_a, duplicate, true); }, "strict ambiguity is analysis error");
        rejects<std::domain_error>([&] { helper.resolve_expression_by_plan_output(unresolved_a, std::make_shared<FailurePlan>()); }, "probe must not swallow non-analysis failure");
        auto lambda = std::make_shared<LambdaFunction>(attr({"a"}), LambdaFunction::Arguments{
            std::make_shared<UnresolvedNamedLambdaVariable>(std::vector<std::string>{"x"})});
        check(helper.resolve_expression_by_plan_output(lambda, leaf, true) == lambda, "unbound lambda skipped top down");
        auto tagged = attr({"a"}); tagged->set_tag_value(LogicalPlan::plan_id_tag, int64_t(0));
        rejects<UnsupportedAnalysisPath>([&] { helper.resolve_expression_by_plan_output(tagged, leaf); }, "Connect plan ID must not silently resolve by name");
        rejects<UnsupportedAnalysisPath>([&] { helper.resolve_expression_by_plan_output(attr({"CURRENT_DATE"}), leaf); }, "literal functions require native binding");
        const auto current_column = std::make_shared<AttributeReference>("CURRENT_DATE", duckdb::LogicalType::INTEGER);
        check(helper.resolve_expression_by_plan_output(attr({"CURRENT_DATE"}), std::make_shared<LocalRelation>(LogicalPlan::Attributes{current_column})) == current_column,
              "column takes priority over literal function");
        const auto kept = helper.resolve_exprs_and_add_missing_attrs({a}, project);
        check(kept.second == project, "complete references need no rewrite");
        project->set_tag_value(marker, 33);
        const auto [added_exprs, added_plan] = helper.resolve_exprs_and_add_missing_attrs({attr({"b"})}, project);
        const auto expanded = std::dynamic_pointer_cast<const Project>(added_plan);
        check(added_exprs[0] == b && expanded && expanded->output().size() == 2 && expanded->output()[1]->expr_id() == b->expr_id() &&
              expanded->get_tag_value(marker) == std::optional<int>(33), "missing field appended with tags, original identity retained");
        auto distinct = std::make_shared<Distinct>(project);
        const auto blocked = helper.resolve_exprs_and_add_missing_attrs({attr({"b"})}, distinct);
        check(!blocked.first[0]->resolved() && blocked.second == distinct, "Distinct is a missing-attribute recursion barrier");
        auto qualified = std::make_shared<SubqueryAlias>("q", project);
        const auto alias_blocked = helper.resolve_exprs_and_add_missing_attrs({attr({"b"})}, qualified);
        check(!alias_blocked.first[0]->resolved() && alias_blocked.second == qualified, "SubqueryAlias recursion barrier");
        auto aggregate = std::make_shared<Aggregate>(LogicalPlan::Expressions{a}, Aggregate::AggregateList{std::make_shared<Alias>(a,"key")}, leaf);
        auto pipe = std::make_shared<PipeOperator>(project);
        const auto pipe_blocked = helper.resolve_exprs_and_add_missing_attrs({attr({"b"})}, pipe);
        check(pipe_blocked.second == pipe && !pipe_blocked.first[0]->resolved(),
            "PipeOperator prevents hidden input attributes from crossing analysis boundary");
        const auto pipe_visible = helper.resolve_exprs_and_add_missing_attrs({attr({"a"})}, pipe);
        check(pipe_visible.second == pipe && pipe_visible.first[0]->semantic_equals(*a),
            "PipeOperator still resolves attributes exposed by its own output");
        const auto grouped = helper.resolve_exprs_and_add_missing_attrs({attr({"a"})}, aggregate);
        check(grouped.first[0] == a && grouped.second->output().size() == 2, "only grouping missing attrs may be appended to aggregate");
        const auto nongrouped = helper.resolve_exprs_and_add_missing_attrs({attr({"b"})}, aggregate);
        check(!nongrouped.first[0]->resolved() && nongrouped.second == aggregate, "non grouping missing attr returns original pair");
        auto list = std::make_shared<AttributeReference>("xs", duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER));
        auto generator_child = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,list});
        auto generator = std::make_shared<Generate>(std::make_shared<Explode>(list), std::vector<int32_t>{0}, false,
            std::nullopt, LogicalPlan::Attributes{std::make_shared<AttributeReference>("col", duckdb::LogicalType::INTEGER)}, generator_child);
        const auto generated = helper.resolve_exprs_and_add_missing_attrs({attr({"a"})}, generator);
        check(std::dynamic_pointer_cast<const Generate>(generated.second)->unrequired_child_index().empty(), "missing generated child attribute restores required inputs");
        AnalysisContext::with_new_analysis_context([&] {
            const auto inner = std::make_shared<LocalRelation>(LogicalPlan::Attributes{});
            check(helper.resolve_outer_ref(unresolved_a) == unresolved_a, "no outer context leaves input");
            AnalysisContext::with_outer_plan(project, [&] {
                const auto outer = helper.resolve_expression_by_plan_output(attr({"a"}), inner, true, true);
                check(dynamic_cast<const OuterReference *>(outer.get()), "last resort resolves outer child reference before variables");
            });
            check(helper.resolve_cols_last_resort(absent) == absent && !helper.lookup_variable({"missing"}), "empty actual variable managers allow unresolved name");
            manager->temp_variable_manager().create({"v"}, {Identifier::of({"session"},"v"), "1", std::make_shared<Literal>(duckdb::Value::INTEGER(1))}, false);
            rejects<UnsupportedAnalysisPath>([&] { helper.resolve_cols_last_resort(attr({"v"})); }, "populated variable state must not be ignored");
            AnalysisContext::ViewMetadata view;
            view.catalog_and_namespace = {"prod", "ns"};
            view.referred_temp_variable_names = {{"v"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<UnsupportedAnalysisPath>([&] { helper.resolve_cols_last_resort(attr({"v", "field"})); },
                    "view recorded variable prefix must reach the unported variable guard");
                auto unrelated = attr({"unrecorded", "field"});
                check(helper.resolve_cols_last_resort(unrelated) == unrelated, "view unrecorded variable prefixes stay hidden");
            });
            view.referred_temp_variable_names = {{"system", "session", "v"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                rejects<UnsupportedAnalysisPath>([&] { helper.resolve_cols_last_resort(attr({"system", "session", "v", "field"})); },
                    "qualified variable candidate excludes nested field before view lookup");
            });
            view.referred_temp_variable_names = {{"system", "session", "v", "field"}};
            AnalysisContext::with_analysis_context(view, 10, [&] {
                auto invalid_name = attr({"system", "session", "v", "field"});
                check(helper.resolve_cols_last_resort(invalid_name) == invalid_name,
                    "source variables have at most three name parts; full four-part allowlist must not match");
            });
            manager->temp_variable_manager().clear();
        });
        const auto unknown_lca = attr({"unknown"});
        check(helper.resolve_lateral_column_alias({unknown_lca})[0] == unknown_lca, "unknown name remains unresolved without an earlier alias");
        check(helper.resolve_lateral_column_alias({a})[0] == a, "resolved LCA list stable");
        std::cout << "ColumnResolutionHelper contracts passed\n";
        return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
