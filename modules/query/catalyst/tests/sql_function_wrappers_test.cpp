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
#include "lemo/catalyst/analysis/sql_function_expression.hpp"
#include "lemo/catalyst/analysis/sql_function_node.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/optimizer/eliminate_sql_function_node.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <iostream>
#include <utility>
#include <thread>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d = duckdb;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Exception, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Exception &) { rejected = true; }
    check(rejected, message);
}
auto integer(int value) { return make_node<Literal>(d::Value::INTEGER(value)); }
auto descriptor(std::optional<bool> deterministic = {}, int64_t timestamp = 123,
                std::map<std::string,std::string> properties = {{"sqlConfig.spark.sql.ansi.enabled","true"},{"other","value"}}, std::string name = "area") {
    return std::make_shared<SQLFunction>(FunctionIdentifier(std::move(name), "db", "cat"),
        PlanSchema{{StructField{"x",d::LogicalType::INTEGER,false,{},{}}}},
        AnnotatedType(d::LogicalType::INTEGER), std::string("x * 2"), std::nullopt,
        std::string("area comment"), deterministic, true, false, std::move(properties), std::string("alice"), timestamp);
}
auto table_descriptor() {
    return std::make_shared<SQLFunction>(FunctionIdentifier("rows", "db"), std::nullopt,
        PlanSchema{{StructField{"v",d::LogicalType::INTEGER,true,{},{}}}}, std::nullopt,
        std::string("select 1"), std::nullopt, std::nullopt, std::nullopt, true,
        std::map<std::string,std::string>{}, std::nullopt, 456);
}
auto project(Expression::Ptr expression, LogicalPlan::Ptr child = make_node<OneRowRelation>()) {
    return make_node<Project>(Project::ProjectList{make_node<Alias>(std::move(expression),"v")},std::move(child));
}
Expression::Ptr selected(const LogicalPlan::Ptr &plan) {
    const auto p = CurrentAccess::get().cast<const Project>(plan);
    check(bool(p), "Project expected");
    return CurrentAccess::get().cast<const Alias>(p->project_list()[0])->child();
}
// Only a pattern carrier for the source constructor guard: this does not
// pretend that TABLE argument parsing, resolution or execution is implemented.
class TableArgumentPattern final:public UnevaluableExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<TableArgumentPattern>;static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{})};}
public:TableArgumentPattern(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnevaluableExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)){}
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "TableArgumentPattern"; }
    std::string arg_string(int32_t) const override { return ""; }
    std::string code_arguments() const override { return ""; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("test leaf");
        return make_node<TableArgumentPattern>();
    }
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION}; }
};
void descriptor_contracts() {
    const auto f = descriptor(), copy = descriptor();
    check(*f == *copy && f->hash_code() == copy->hash_code(), "full descriptor value equality/hash");
    check(f->name() == FunctionIdentifier("area","db","cat") && f->input_param().value().fields.size() == 1 &&
        !f->input_param().value().fields.at(0).nullable && f->get_scalar_func_return_type().native_type == d::LogicalType::INTEGER,
        "qualified identifier, full input schema and native scalar result retained");
    check(f->expr_text() == std::optional<std::string>("x * 2") && !f->query_text() &&
        f->comment() == std::optional<std::string>("area comment") && !f->deterministic() &&
        f->contains_sql() == std::optional<bool>(true) && !f->is_table_func() &&
        f->owner() == std::optional<std::string>("alice") && f->create_time_ms() == 123 && f->language() == RoutineLanguage::SQL,
        "all routine metadata fields preserved without host clock lookup");
    check(f->get_sql_configs() == std::map<std::string,std::string>{{"spark.sql.ansi.enabled","true"}},
        "only sqlConfig prefix stripped; captured config retained");
    check(!(*f == *descriptor(false)) && !(*f == *descriptor({},124)) &&
        !(*f == *descriptor({},123,{{"other","changed"}})), "semantic metadata participates in descriptor identity");
    const auto table = table_descriptor();
    check(table->is_table_func() && table->get_table_func_return_cols().fields.at(0).name == "v", "native table result schema retained");
    rejects<CatalystInternalError>([&] { f->get_table_func_return_cols(); }, "scalar cannot expose table result");
    rejects<CatalystInternalError>([&] { table->get_scalar_func_return_type(); }, "table cannot expose scalar result");
    rejects<std::logic_error>([&] { f->to_catalog_function(); }, "catalog persistence explicitly unsupported");
    rejects<std::logic_error>([&] { f->to_expression_info(); }, "property encoding explicitly unsupported");
    auto construct = [&](SQLFunction::ReturnType result, std::optional<std::string> body, bool table_flag) {
        return std::make_shared<SQLFunction>(FunctionIdentifier("f"),std::nullopt,std::move(result),std::move(body),
            std::nullopt,std::nullopt,std::nullopt,std::nullopt,table_flag,std::map<std::string,std::string>{},std::nullopt,0);
    };
    rejects<std::invalid_argument>([&] { construct(AnnotatedType(d::LogicalType::INTEGER),{},false); }, "missing both body options rejected");
    rejects<std::invalid_argument>([&] { construct(AnnotatedType(d::LogicalType::INTEGER),"x",true); }, "scalar return/table flag mismatch rejected");
    rejects<std::invalid_argument>([&] { construct(PlanSchema{},"x",false); }, "table return/scalar flag mismatch rejected");
    check(construct(AnnotatedType(d::LogicalType::INTEGER),"",false)->expr_text().has_value(),
        "source Option presence check permits present empty body; parsing remains separate");
}
void expression_contracts() {
    const auto f = descriptor();
    auto display = make_node<AttributeReference>("display_only",d::LogicalType::VARCHAR);
    auto body = make_node<AttributeReference>("body",d::LogicalType::INTEGER,false);
    auto scalar = make_node<SQLScalarFunction>(f,Expression::Children{display},body);
    check(scalar->function() && scalar->function()!=f && *scalar->function()==*f && scalar->function()==scalar->function(),"native descriptor snapshot preserves full value and stable owned payload");
    check(scalar->children().size() == 1 && scalar->child() == body && scalar->inputs()[0] == display &&
        scalar->references().contains(*body) && !scalar->references().contains(*display), "display inputs excluded from executable child and references");
    check(scalar->data_type() == d::LogicalType::INTEGER && scalar->type_annotations() == body->type_annotations() &&
        !scalar->nullable() && !scalar->foldable() && scalar->deterministic() &&
        scalar->tree_pattern_bits().contains_pattern(TreePattern::SQL_SCALAR_FUNCTION), "source wrapper type/nullability/determinism/pattern");
    check(scalar->sql() == f->name().to_string() + "(" + display->sql() + ")", "SQL display uses original arguments");
    auto different_display = make_node<SQLScalarFunction>(f,Expression::Children{integer(99)},body);
    check(!scalar->fast_equals(*different_display) && scalar->semantic_equals(*different_display), "canonical identity removes only display inputs");
    auto canonical = CurrentAccess::get().cast<const SQLScalarFunction>(scalar->canonicalized());
    check(canonical && canonical->inputs().empty() && canonical->child()->fast_equals(*body->canonicalized()), "canonical wrapper keeps canonical executable body");
    auto false_flag = make_node<SQLScalarFunction>(descriptor(false),Expression::Children{},integer(1));
    auto outer = make_node<SQLScalarFunction>(f,Expression::Children{},false_flag);
    check(!false_flag->deterministic() && !outer->deterministic(), "function declaration and executable child both constrain determinism");
    auto nullable = make_node<SQLScalarFunction>(f,Expression::Children{},make_node<Literal>(d::Value(d::LogicalType::INTEGER)));
    check(nullable->nullable() && !nullable->foldable(), "null body propagates nullability while Unevaluable stays nonfoldable");
    auto replaced = CurrentAccess::get().cast<const SQLScalarFunction>(scalar->with_new_children({integer(2)}));
    check(replaced && replaced->function() == scalar->function() && replaced->inputs()[0] == display && replaced->child() != body && scalar->child() == body,
        "immutable child rebuild retains source metadata and display arguments");
    auto raw = make_node<SQLFunctionExpression>("display_name",f,Expression::Children{body},AnnotatedType(d::LogicalType::INTEGER));
    check(raw->function() && raw->function()!=f && *raw->function()==*f && raw->function()==raw->function(),"native descriptor snapshot preserves full value and stable owned payload");
    check(raw->children()[0] == body && raw->nullable() && !raw->foldable() && raw->pretty_name() == "display_name" &&
        raw->data_type() == d::LogicalType::INTEGER && raw->tree_pattern_bits().contains_pattern(TreePattern::SQL_FUNCTION_EXPRESSION), "unexpanded expression full fields and pattern");
    auto raw_copy = CurrentAccess::get().cast<const SQLFunctionExpression>(raw->with_new_children({integer(3)}));
    check(raw_copy && raw_copy->function() == raw->function() && raw_copy->name() == raw->name() && raw_copy->return_type() == raw->return_type(), "raw expression children rewrite preserves descriptor and optional type");
    auto unknown = make_node<SQLFunctionExpression>("f",f,Expression::Children{},std::nullopt);
    rejects<std::bad_optional_access>([&] { unknown->data_type(); }, "absent source returnType.get rejects instead of inventing a type");
}
void plan_and_cleanup_contracts() {
    const auto f = descriptor(); auto row = make_node<OneRowRelation>();
    auto output = make_node<AttributeReference>("v",d::LogicalType::INTEGER);
    auto relation = make_node<LocalRelation>(LogicalPlan::Attributes{output});
    auto node = make_node<SQLFunctionNode>(f,relation);
    check(node->function() && node->function()!=f && *node->function()==*f && node->function()==node->function(),"native descriptor snapshot preserves full value and stable owned payload");
    check(node->output().at(0) == output && node->expressions().empty() && !make_node<SQLFunctionNode>(f,row)->max_rows(), "plain SQL function container preserves output without new cardinality promise");
    auto rewritten = CurrentAccess::get().cast<const SQLFunctionNode>(node->with_new_children({row}));
    check(rewritten && rewritten->function() == node->function() && rewritten->child() == row && node->child() == relation, "plan container immutable child rebuild");
    auto table = make_node<SQLTableFunction>("table_display",table_descriptor(),LogicalPlan::Expressions{integer(7)},LogicalPlan::Attributes{output});
    check(table->children().empty() && table->inputs().size() == 1 && table->output().at(0) == output && table->expressions().size() == 2 &&
        table->tree_pattern_bits().contains_pattern(TreePattern::SQL_TABLE_FUNCTION), "table placeholder retains inputs/output as expression fields and leaf pattern");
    auto table_rewrite = CurrentAccess::get().cast<const SQLTableFunction>(table->transform_expressions([](const Expression::Ptr &e)->std::optional<Expression::Ptr> {
        if (CurrentAccess::get().cast<const Literal>(e)) return integer(8);
        return {};
    }));
    check(table_rewrite && table_rewrite->function() == table->function() && table_rewrite->name() == "table_display" &&
        table_rewrite->output().at(0) == output && table_rewrite->inputs().at(0)->fast_equals(*integer(8)), "table placeholder ordinary expression rebuild retains all metadata");
    auto pattern = make_node<TableArgumentPattern>();
    auto check_table_error = [&](auto action,const std::string &name) {
        bool rejected = false;
        try { action(); } catch(const AnalysisException &e) {
            rejected = true;
            check(e.condition == "TABLE_VALUED_ARGUMENTS_NOT_YET_IMPLEMENTED_FOR_SQL_FUNCTIONS" && e.sql_state == "0A000" &&
                e.parameters.at("action") == "call" && e.parameters.at("functionName") == name, "source TABLE guard structured error");
        }
        check(rejected, "TABLE argument rejected at construction");
    };
    check_table_error([&] { make_node<SQLFunctionNode>(f,project(pattern)); },FunctionIdentifier("area").quoted_string());
    check_table_error([&] { make_node<SQLTableFunction>("table_display",table_descriptor(),LogicalPlan::Expressions{pattern},LogicalPlan::Attributes{output}); },FunctionIdentifier("table_display").quoted_string());
    for (const auto &entry : std::vector<std::pair<std::string, std::string>>{{"a.b", "`a`.`b`"}, {"`a.b`.`c``d`", "`a.b`.`c``d`"}}) {
        const auto named = descriptor({}, 123, {}, entry.first);
        check_table_error([&] { make_node<SQLFunctionNode>(named, project(pattern)); }, entry.second);
        check_table_error([&] { make_node<SQLFunctionNode>(PlanningSQLFunctionValue(*named), project(pattern)); }, entry.second);
        check_table_error([&] { make_node<SQLTableFunction>(entry.first, table_descriptor(), LogicalPlan::Expressions{pattern}, LogicalPlan::Attributes{output}); }, entry.second);
        check_table_error([&] { make_node<SQLTableFunction>(entry.first, PlanningSQLFunctionValue(*table_descriptor()), LogicalPlan::Expressions{pattern}, LogicalPlan::Attributes{output}); }, entry.second);
    }
    auto rule=make_node<EliminateSQLFunctionNode>();
    check(rule->apply(node) == relation && rule->apply(relation) == relation, "remove SQL query container and preserve ordinary plan identity");
    // Source transformDown does not reapply the rule to a replacement root.
    check(rule->apply(make_node<SQLFunctionNode>(f,node)) == node, "one source pass does not invent adjacent-root flattening");
    auto body = integer(42); auto scalar = make_node<SQLScalarFunction>(f,Expression::Children{integer(21)},body);
    auto inner = project(scalar); inner->set_analyzed();
    auto cleaned = rule->apply(inner);
    check(selected(cleaned) == body && selected(inner) == scalar && rule->apply(cleaned) == cleaned, "cleanup after analysis exposes only native executable body and remains immutable");
    auto wrapped_inner = make_node<SQLFunctionNode>(f,project(integer(9)));
    auto subquery = make_node<ScalarSubquery>(wrapped_inner);
    auto outer_plan = project(subquery);
    auto outer_clean = CurrentAccess::get().cast<const ScalarSubquery>(selected(rule->apply(outer_plan)));
    check(outer_clean && outer_clean->expr_id() == subquery->expr_id() && outer_clean->plan() == wrapped_inner->child(), "cleanup traverses held subquery plans preserving expression identity");
    auto nested_host = project(make_node<ScalarSubquery>(inner));
    auto cleaned_sub = CurrentAccess::get().cast<const ScalarSubquery>(selected(rule->apply(nested_host)));
    check(cleaned_sub && selected(cleaned_sub->plan()) == body, "cleanup removes scalar wrappers inside subquery expressions");
    auto raw = make_node<SQLFunctionExpression>("area",f,Expression::Children{integer(1)},AnnotatedType(d::LogicalType::INTEGER));
    rejects<CatalystInternalError>([&] { rule->apply(project(raw)); }, "unexpanded scalar cannot leak past analysis cleanup");
    rejects<CatalystInternalError>([&] { rule->apply(table); }, "unexpanded table cannot leak past analysis cleanup");
    rejects<CatalystInternalError>([&] { rule->apply(project(make_node<ScalarSubquery>(project(raw)))); }, "unexpanded scalar rejected inside held subquery too");
    rejects<std::invalid_argument>([&] { rule->apply({}); }, "null cleanup input rejected");
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    check(compiler.evaluate_constant(selected(cleaned)) == d::Value::INTEGER(42), "actual native compiler evaluates cleaned body without a second UDF evaluator");
}
void description_diagnostics_contracts() {
    const auto f = descriptor(false, 987654321, {{"preserved.property", "preserved.value"}});
    const auto row = make_node<OneRowRelation>();
    const auto container = make_node<SQLFunctionNode>(f, row);
    const auto code = container->as_code();
    check(code.find("987654321") != std::string::npos && code.find("preserved.value") != std::string::npos &&
        code.find("area comment") != std::string::npos && code.find("alice") != std::string::npos && code.find("x * 2") != std::string::npos &&
        code.find("\"deterministic\":false") != std::string::npos && code.find("\"containsSQL\":true") != std::string::npos,
        "function container code retains full twelve-field routine declaration beyond its short stringArgs name");
    check(container->to_json().find("987654321") != std::string::npos && container->to_json().find("preserved.property") != std::string::npos,
        "function container JSON retains declaration distinctions");
    LogicalPlan::Expressions inputs;
    LogicalPlan::Attributes output;
    for (int i = 0; i < 31; ++i) {
        inputs.push_back(integer(i));
        output.push_back(make_node<AttributeReference>("routine_out_" + std::to_string(i), d::LogicalType::INTEGER));
    }
    const auto table = make_node<SQLTableFunction>("display", table_descriptor(), inputs, output);
    check(table->as_code().find("routine_out_30") != std::string::npos && table->to_json().find("routine_out_30") != std::string::npos &&
        table->as_code().find("select 1") != std::string::npos && table->to_json().find("\"queryText\":\"select 1\"") != std::string::npos,
        "table function diagnostics preserve all inputs/output and complete declaration without display truncation");
    const auto clone = CurrentAccess::get().cast<const SQLTableFunction>(table->clone());
    check(clone && clone != table && clone->fast_equals(*table) && clone->hash_code() == table->hash_code() &&
        clone->function() == table->function() && clone->output() == table->output() && clone->as_code() == table->as_code(),
        "routine leaf cloning retains stable closed declaration and ordered expression slots");
    auto changed = make_node<SQLTableFunction>("display", table_descriptor(), inputs, LogicalPlan::Attributes{output.back(), output.front()});
    check(!changed->fast_equals(*table) && changed->as_code() != table->as_code(), "table output order and arity remain product distinctions");
    const auto bad_attribute = [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
        if (CurrentAccess::get().cast<const Attribute>(e)) return integer(4);
        return {};
    };
    rejects<std::invalid_argument>([&] { table->transform_expressions(bad_attribute); }, "table output replacement remains typed");
}

void context_contracts() {
    SQLFunctionContext::reset();
    check(SQLFunctionContext::get().nested_sql_function_depth() == 0, "source initial depth");
    struct ExpectedFailure {};
    const int result = SQLFunctionContext::with_sql_function([&] {
        check(SQLFunctionContext::get().nested_sql_function_depth() == 1, "outer depth entered");
        try {
            SQLFunctionContext::with_sql_function([&] {
                check(SQLFunctionContext::get().nested_sql_function_depth() == 2, "nested depth entered");
                throw ExpectedFailure{};
            });
        } catch(const ExpectedFailure &) {}
        check(SQLFunctionContext::get().nested_sql_function_depth() == 1, "exception restores surrounding depth");
        int worker_depth = -1;
        std::thread worker([&] { worker_depth = SQLFunctionContext::get().nested_sql_function_depth(); });
        worker.join(); check(worker_depth == 0, "analysis context remains thread local");
        return 7;
    });
    check(result == 7 && SQLFunctionContext::get().nested_sql_function_depth() == 0, "normal completion returns value and restores depth");
    SQLFunctionContext::with_sql_function([&] { SQLFunctionContext::reset(); check(SQLFunctionContext::get().nested_sql_function_depth() == 0, "reset removes active context value"); });
    check(SQLFunctionContext::get().nested_sql_function_depth() == 0, "scope cleanup restores original context after reset");
}
}

TEST(CatalystSqlFunctionWrappers, DescriptorContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { descriptor_contracts(); });
}

TEST(CatalystSqlFunctionWrappers, ExpressionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { expression_contracts(); });
}

TEST(CatalystSqlFunctionWrappers, PlanAndCleanupContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { plan_and_cleanup_contracts(); });
}

TEST(CatalystSqlFunctionWrappers, DescriptionDiagnosticsContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { description_diagnostics_contracts(); });
}

TEST(CatalystSqlFunctionWrappers, ContextContracts) {
    context_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
