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
#include "cspark/catalyst/analysis/extract_window_expressions.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/window_functions.hpp"
#include "cspark/catalyst/expressions/named_argument_expression.hpp"
#include "cspark/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class AggregateFixture final:public AggregateFunction {
public:
    explicit AggregateFixture(Children args):children_(std::move(args)){}
    const Children &children()const override{return children_;}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return std::make_shared<AggregateFixture>(std::move(children));}
private:const Children children_;
};

// Metadata-only input expression and window descriptor; no evaluator or state.
class Scalar : public UnevaluableExpression<Expression> {
public:
    explicit Scalar(Children children) : children_(std::move(children)) {}
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "ScalarDescriptionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Scalar>(std::move(children)); }
private: const Children children_;
};
class Function final : public Scalar, public WindowFunction {
public:
    using Scalar::Scalar;
    std::string node_name() const override { return "WindowFunctionDescriptionFixture"; }
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<Function>(std::move(children)); }
};
auto alias(Expression::Ptr child, std::string name) { return std::make_shared<Alias>(std::move(child), std::move(name)); }
auto yes() { return std::make_shared<Literal>(duckdb::Value::BOOLEAN(true)); }
auto aggregate(Expression::Ptr child, std::optional<Expression::Ptr> filter = {}) {
    return std::make_shared<AggregateExpression>(std::make_shared<AggregateFixture>(Expression::Children{child}), AggregateMode::Complete, false, filter);
}
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    std::shared_ptr<AttributeReference> a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BIGINT);
    std::shared_ptr<AttributeReference> b = std::make_shared<AttributeReference>("b", duckdb::LogicalType::BIGINT);
    std::shared_ptr<LocalRelation> data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq(LogicalPlan::Attributes{a,b})};
    ExtractWindowExpressions rule;
    auto spec(Expression::Children partition = {}, bool full = false, bool descending = false) {
        auto frame = std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(),
            full ? Expression::Ptr(std::make_shared<UnboundedFollowing>()) : Expression::Ptr(std::make_shared<CurrentRow>()));
        auto order = compiler.bind_order(std::make_shared<SortOrder>(a, descending ? SortDirection::descending() : SortDirection::ascending()));
        return std::make_shared<WindowSpecDefinition>(partition, SortOrder::Ordering{order}, frame);
    }
    auto window(Expression::Children arguments, std::shared_ptr<const WindowSpecDefinition> spec) {
        return std::make_shared<WindowExpression>(std::make_shared<Function>(arguments), std::move(spec));
    }
};
std::vector<std::shared_ptr<const Window>> windows(const LogicalPlan::Ptr &plan) {
    std::vector<std::shared_ptr<const Window>> result;
    plan->foreach([&](const auto &node) { if (auto window = std::dynamic_pointer_cast<const Window>(node)) result.push_back(window); });
    return result;
}
template<class F> AnalysisException error(F action, const std::string &condition) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition == condition, "source window extraction error"); return e; }
    throw std::runtime_error("expected window extraction error");
}
void project_extraction() {
    Fixture f;
    auto complex = std::make_shared<Scalar>(Expression::Children{f.a,f.b});
    auto argument = std::make_shared<NamedArgumentExpression>("input", complex);
    auto spec = f.spec({f.b});
    auto selected = alias(f.window({complex, std::make_shared<Scalar>(Expression::Children{f.a,f.b}), argument}, spec), "ranked");
    Origin origin; origin.line = 9;
    auto input = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<Project>(Project::ProjectList{f.a, selected}, f.data); });
    const TreeNodeTag<int> tag{"extract_window_fixture"}; input->set_tag_value(tag, 4);
    auto result = std::dynamic_pointer_cast<const Project>(f.rule.apply(input));
    auto ws = windows(result); check(ws.size() == 1, "window expression extracted to exactly one Window");
    auto lower = std::dynamic_pointer_cast<const Project>(ws[0]->child());
    check(lower && lower->child() == f.data && lower->project_list().size() == 4, "regular outputs plus canonical input/named argument and partition extraction");
    check(lower->project_list()[1]->name() == "_w0" && lower->project_list()[2]->name() == "_w1" && lower->project_list()[3]->expr_id() == f.b->expr_id(),
        "LinkedHashMap extraction has stable first insertion order");
    const auto window_alias = std::dynamic_pointer_cast<const Alias>(ws[0]->window_expressions()[0]);
    const auto function = std::dynamic_pointer_cast<const Function>(std::dynamic_pointer_cast<const WindowExpression>(window_alias->child())->window_function());
    auto first = std::dynamic_pointer_cast<const Attribute>(function->children()[0]);
    auto second = std::dynamic_pointer_cast<const Attribute>(function->children()[1]);
    auto named = std::dynamic_pointer_cast<const NamedArgumentExpression>(function->children()[2]);
    check(first && second && first->expr_id() == second->expr_id() && named && named->key() == "input" &&
        std::dynamic_pointer_cast<const Attribute>(named->value())->expr_id() != first->expr_id(), "canonical ordinary input dedup and named argument key retained");
    check(result->output().size() == 2 && result->output()[0]->expr_id() == f.a->expr_id() &&
        result->output()[1]->expr_id() == selected->expr_id() && window_alias->expr_id() == selected->expr_id(), "original select output and direct window Alias identity restored");
    check(result->get_tag_value(tag) == 4 && result->origin().line == 9 && !result->analyzed() && f.rule.apply(result) == result, "tree metadata and stable rule without marking analyzed");
    auto marked = std::make_shared<Project>(Project::ProjectList{selected}, f.data); marked->set_analyzed();
    check(f.rule.apply(marked) == marked, "already analyzed tree skipped");
    auto unresolved = std::make_shared<UnresolvedFunction>(std::vector<std::string>{"unknown"}, Expression::Children{}, false);
    auto waiting = std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<WindowExpression>(unresolved, spec), "pending")}, f.data);
    check(f.rule.apply(waiting) == waiting, "unresolved expressions wait for analysis");
}
void grouping_and_nested_outputs() {
    Fixture f;
    auto one = f.window({f.a}, f.spec({}, false));
    auto same_key_other_frame = f.window({f.b}, f.spec({}, true));
    auto other_key = f.window({f.a}, f.spec({f.b}));
    auto combined = alias(std::make_shared<Scalar>(Expression::Children{one, other_key}), "combined");
    auto input = std::make_shared<Project>(Project::ProjectList{combined, alias(same_key_other_frame, "other_frame")}, f.data);
    auto result = f.rule.apply(input); auto ws = windows(result);
    check(ws.size() == 2 && ws[1]->partition_spec().empty() && ws[0]->partition_spec().size() == 1,
        "first encountered window group is deepest and insertion order is deterministic");
    check(ws[1]->window_expressions().size() == 2 && ws[0]->window_expressions().size() == 1,
        "group key excludes frame while preserving distinct frame expressions");
    check(ws[1]->window_expressions()[0]->name() == "_we0" && ws[0]->window_expressions()[0]->name() == "_we1" &&
        result->output()[0]->expr_id() == combined->expr_id(), "multiple unaliased windows get stable internal names and outer output identity");
    auto literal = std::make_shared<Literal>(duckdb::Value::BIGINT(0));
    check(window_function_type(literal) == WindowFunctionType::SQL, "source classifier defaults to SQL when optimization removes function");
}
void aggregate_and_having() {
    Fixture f;
    auto ordinary = alias(aggregate(f.a), "ordinary");
    auto inner = aggregate(f.b);
    auto windowed = alias(std::make_shared<WindowExpression>(aggregate(inner), f.spec()), "windowed");
    auto input = std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a}, Aggregate::AggregateList{ordinary,windowed}, f.data);
    auto result = f.rule.apply(input); auto ws = windows(result);
    check(ws.size() == 1 && result->output().size() == 2 && result->output()[0]->expr_id() == ordinary->expr_id() &&
        result->output()[1]->expr_id() == windowed->expr_id(), "aggregate window extraction restores original output");
    auto lower = std::dynamic_pointer_cast<const Aggregate>(ws[0]->child());
    check(lower && lower->aggregate_expressions().size() == 3 && lower->aggregate_expressions()[0] == ordinary &&
        std::dynamic_pointer_cast<const Alias>(lower->aggregate_expressions()[1])->child()->fast_equals(*inner) &&
        lower->aggregate_expressions()[2]->expr_id() == f.a->expr_id() && lower->grouping_expressions()[0] == f.a,
        "nested aggregate input and missing window ORDER BY grouping key are projected by lower Aggregate");
    auto having = std::make_shared<UnresolvedHaving>(yes(), input);
    auto with_having = f.rule.apply(having); auto having_windows = windows(with_having);
    auto filter = std::dynamic_pointer_cast<const Filter>(having_windows[0]->child());
    check(filter && filter->condition() == having->having_condition() && std::dynamic_pointer_cast<const Aggregate>(filter->child()), "HAVING handled before child rewrite: Aggregate then Filter then Window");
    auto alias_ref = std::make_shared<LateralColumnAliasReference>(ordinary->to_attribute(), std::vector<std::string>{"ordinary"}, ordinary->to_attribute());
    auto with_lca = std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a}, Aggregate::AggregateList{alias(alias_ref,"later"),windowed}, f.data);
    check(f.rule.apply(with_lca) == with_lca, "aggregate LCA waits for preceding LCA resolution");
    auto invalid_having = std::make_shared<UnresolvedHaving>(yes(), with_lca);
    auto e = error([&] { f.rule.apply(invalid_having); }, "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING");
    check(e.sql_state == "0A000" && e.parameters.at("lca") == "`ordinary`", "HAVING+window LCA source error");
}
void errors() {
    Fixture f;
    auto window = f.window({f.a}, f.spec());
    auto where = error([&] { f.rule.apply(std::make_shared<Filter>(window, f.data)); }, "_LEGACY_ERROR_TEMP_1034");
    auto having = error([&] { f.rule.apply(std::make_shared<UnresolvedHaving>(window, f.data)); }, "_LEGACY_ERROR_TEMP_1034");
    check(where.parameters.at("clauseName") == "WHERE" && having.parameters.at("clauseName") == "HAVING" && where.sql_state.empty(), "clause errors before general child/resolve checks");
    auto filtered = alias(std::make_shared<WindowExpression>(aggregate(f.a, yes()), f.spec()), "filtered");
    error([&] { f.rule.apply(std::make_shared<Project>(Project::ProjectList{filtered}, f.data)); }, "_LEGACY_ERROR_TEMP_1030");
    auto invalid = alias(aggregate(window), "invalid");
    error([&] { f.rule.apply(std::make_shared<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{invalid}, f.data)); }, "_LEGACY_ERROR_TEMP_1031");
}
} // namespace
int main() {
    try { project_extraction(); grouping_and_nested_outputs(); aggregate_and_having(); errors(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
