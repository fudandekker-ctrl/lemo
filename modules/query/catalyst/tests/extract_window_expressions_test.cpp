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
#include "lemo/catalyst/analysis/extract_window_expressions.hpp"
#include "lemo/catalyst/analysis/unresolved_having.hpp"
#include "lemo/catalyst/analysis/unresolved_function.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class AggregateFixture final:public AggregateFunction {
private:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct NodeFactory<AggregateFixture>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children) {return {capture_origin(),{FieldCodec<Children>::store(access,children)}};}
public:
    AggregateFixture(PlanningOwnerAccess &access,GCArgs &&args) noexcept : AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return make<AggregateFixture>(std::move(children));}
private:PlanningFields<StoredChildren> fields_;
};

// Metadata-only input expression and window descriptor; no evaluator or state.
class Scalar : public UnevaluableExpression<Expression> {
protected:
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct BaseGCArgs {PreparedOrigin origin;std::tuple<StoredChildren> fields;};
    static BaseGCArgs prepare_base(PlanningOwnerAccess &access,Children children) {return {capture_origin(),{FieldCodec<Children>::store(access,children)}};}
    Scalar(PlanningOwnerAccess &access,BaseGCArgs &&args) noexcept : UnevaluableExpression(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
private:
    struct GCArgs {BaseGCArgs base;};friend struct NodeFactory<Scalar>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children) {return {prepare_base(access,std::move(children))};}
public:
    Scalar(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Scalar(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *v) const override {UnevaluableExpression::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "ScalarDescriptionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return make<Scalar>(std::move(children)); }
private: PlanningFields<StoredChildren> fields_;
};
class Function final : public Scalar, public WindowFunction {
private:
    struct GCArgs {BaseGCArgs base;};friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children) {return {prepare_base(access,std::move(children))};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Scalar(access,std::move(args.base)) {}
    void Trace(cppgc::Visitor *v) const override {Scalar::Trace(v);WindowFunction::Trace(v);}
    std::string node_name() const override { return "WindowFunctionDescriptionFixture"; }
protected:
    Ptr copy_with_children(Children children) const override { return make<Function>(std::move(children)); }
};
auto alias(Expression::Ptr child, std::string name) { return make<Alias>(std::move(child), std::move(name)); }
auto yes() { return make<Literal>(duckdb::Value::BOOLEAN(true)); }
auto aggregate(Expression::Ptr child, std::optional<Expression::Ptr> filter = {}) {
    return make<AggregateExpression>(make<AggregateFixture>(Expression::Children{child}), AggregateMode::Complete, false, filter);
}
struct Fixture {
    duckdb::DuckDB database{nullptr}; duckdb::Connection connection{database};
    PlanningBorrow<const AttributeReference> a = make<AttributeReference>("a", duckdb::LogicalType::BIGINT);
    PlanningBorrow<const AttributeReference> b = make<AttributeReference>("b", duckdb::LogicalType::BIGINT);
    PlanningBorrow<const LocalRelation> data = make<LocalRelation>(LogicalPlan::Attributes{a,b});
    lemo::CatalystExpressionCompiler compiler{connection, AttributeSeq(LogicalPlan::Attributes{a,b})};
    PlanningBorrow<const ExtractWindowExpressions> rule=make<ExtractWindowExpressions>();
    auto spec(Expression::Children partition = {}, bool full = false, bool descending = false) {
        auto frame = make<SpecifiedWindowFrame>(RowFrame, make<UnboundedPreceding>(),
            full ? Expression::Ptr(make<UnboundedFollowing>()) : Expression::Ptr(make<CurrentRow>()));
        auto order = compiler.bind_order(make<SortOrder>(a, descending ? SortDirection::descending() : SortDirection::ascending()));
        return make<WindowSpecDefinition>(partition, SortOrder::Ordering{order}, frame);
    }
    auto window(Expression::Children arguments, PlanningBorrow<const WindowSpecDefinition> spec) {
        return make<WindowExpression>(make<Function>(arguments), std::move(spec));
    }
};
std::vector<PlanningBorrow<const Window>> windows(const LogicalPlan::Ptr &plan) {
    std::vector<PlanningBorrow<const Window>> result;
    plan->foreach([&](const auto &node) { if (auto window = cast<const Window>(node)) result.push_back(window); });
    return result;
}
template<class F> AnalysisException error(F action, const std::string &condition) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition == condition, "source window extraction error"); return e; }
    throw std::runtime_error("expected window extraction error");
}
void project_extraction() {
    Fixture f;
    auto complex = make<Scalar>(Expression::Children{f.a,f.b});
    auto argument = make<NamedArgumentExpression>("input", complex);
    auto spec = f.spec({f.b});
    auto selected = alias(f.window({complex, make<Scalar>(Expression::Children{f.a,f.b}), argument}, spec), "ranked");
    Origin origin; origin.line = 9;
    auto input = CurrentOrigin::with_origin(origin, [&] { return make<Project>(Project::ProjectList{f.a, selected}, f.data); });
    const TreeNodeTag<int> tag{"extract_window_fixture"}; input->set_tag_value(tag, 4);
    auto result = cast<const Project>(f.rule->apply(input));
    auto ws = windows(result); check(ws.size() == 1, "window expression extracted to exactly one Window");
    auto lower = cast<const Project>(ws.at(0)->child());
    check(lower && lower->child() == f.data && lower->project_list().size() == 4, "regular outputs plus canonical input/named argument and partition extraction");
    check(lower->project_list()[1]->name() == "_w0" && lower->project_list()[2]->name() == "_w1" && lower->project_list()[3]->expr_id() == f.b->expr_id(),
        "LinkedHashMap extraction has stable first insertion order");
    const auto window_alias = cast<const Alias>(ws.at(0)->window_expressions().at(0));
    const auto function = cast<const Function>(cast<const WindowExpression>(window_alias->child())->window_function());
    auto first = cast<const Attribute>(function->children()[0]);
    auto second = cast<const Attribute>(function->children()[1]);
    auto named = cast<const NamedArgumentExpression>(function->children()[2]);
    check(first && second && first->expr_id() == second->expr_id() && named && named->key() == "input" &&
        cast<const Attribute>(named->value())->expr_id() != first->expr_id(), "canonical ordinary input dedup and named argument key retained");
    check(result->output().size() == 2 && result->output().at(0)->expr_id() == f.a->expr_id() &&
        result->output().at(1)->expr_id() == selected->expr_id() && window_alias->expr_id() == selected->expr_id(), "original select output and direct window Alias identity restored");
    check(result->get_tag_value(tag) == 4 && result->origin().line == 9 && !result->analyzed() && f.rule->apply(result) == result, "tree metadata and stable rule without marking analyzed");
    auto marked = make<Project>(Project::ProjectList{selected}, f.data); marked->set_analyzed();
    check(f.rule->apply(marked) == marked, "already analyzed tree skipped");
    auto unresolved = make<UnresolvedFunction>(std::vector<std::string>{"unknown"}, Expression::Children{}, false);
    auto waiting = make<Project>(Project::ProjectList{alias(make<WindowExpression>(unresolved, spec), "pending")}, f.data);
    check(f.rule->apply(waiting) == waiting, "unresolved expressions wait for analysis");
}
void grouping_and_nested_outputs() {
    Fixture f;
    auto one = f.window({f.a}, f.spec({}, false));
    auto same_key_other_frame = f.window({f.b}, f.spec({}, true));
    auto other_key = f.window({f.a}, f.spec({f.b}));
    auto combined = alias(make<Scalar>(Expression::Children{one, other_key}), "combined");
    auto input = make<Project>(Project::ProjectList{combined, alias(same_key_other_frame, "other_frame")}, f.data);
    auto result = f.rule->apply(input); auto ws = windows(result);
    check(ws.size() == 2 && ws.at(1)->partition_spec().empty() && ws.at(0)->partition_spec().size() == 1,
        "first encountered window group is deepest and insertion order is deterministic");
    check(ws.at(1)->window_expressions().size() == 2 && ws.at(0)->window_expressions().size() == 1,
        "group key excludes frame while preserving distinct frame expressions");
    check(ws.at(1)->window_expressions().at(0)->name() == "_we0" && ws.at(0)->window_expressions().at(0)->name() == "_we1" &&
        result->output().at(0)->expr_id() == combined->expr_id(), "multiple unaliased windows get stable internal names and outer output identity");
    auto literal = make<Literal>(duckdb::Value::BIGINT(0));
    check(window_function_type(literal) == WindowFunctionType::SQL, "source classifier defaults to SQL when optimization removes function");
}
void aggregate_and_having() {
    Fixture f;
    auto ordinary = alias(aggregate(f.a), "ordinary");
    auto inner = aggregate(f.b);
    auto windowed = alias(make<WindowExpression>(aggregate(inner), f.spec()), "windowed");
    auto input = make<Aggregate>(LogicalPlan::Expressions{f.a}, Aggregate::AggregateList{ordinary,windowed}, f.data);
    auto result = f.rule->apply(input); auto ws = windows(result);
    check(ws.size() == 1 && result->output().size() == 2 && result->output().at(0)->expr_id() == ordinary->expr_id() &&
        result->output().at(1)->expr_id() == windowed->expr_id(), "aggregate window extraction restores original output");
    auto lower = cast<const Aggregate>(ws.at(0)->child());
    check(lower && lower->aggregate_expressions().size() == 3 && lower->aggregate_expressions().at(0) == ordinary &&
        cast<const Alias>(lower->aggregate_expressions().at(1))->child()->fast_equals(*inner) &&
        lower->aggregate_expressions().at(2)->expr_id() == f.a->expr_id() && lower->grouping_expressions().at(0) == f.a,
        "nested aggregate input and missing window ORDER BY grouping key are projected by lower Aggregate");
    auto having = make<UnresolvedHaving>(yes(), input);
    auto with_having = f.rule->apply(having); auto having_windows = windows(with_having);
    auto filter = cast<const Filter>(having_windows.at(0)->child());
    check(filter && filter->condition() == having->having_condition() && cast<const Aggregate>(filter->child()), "HAVING handled before child rewrite: Aggregate then Filter then Window");
    auto alias_ref = make<LateralColumnAliasReference>(ordinary->to_attribute(), std::vector<std::string>{"ordinary"}, ordinary->to_attribute());
    auto with_lca = make<Aggregate>(LogicalPlan::Expressions{f.a}, Aggregate::AggregateList{alias(alias_ref,"later"),windowed}, f.data);
    check(f.rule->apply(with_lca) == with_lca, "aggregate LCA waits for preceding LCA resolution");
    auto invalid_having = make<UnresolvedHaving>(yes(), with_lca);
    auto e = error([&] { f.rule->apply(invalid_having); }, "UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING");
    check(e.sql_state == "0A000" && e.parameters.at("lca") == "`ordinary`", "HAVING+window LCA source error");
}
void errors() {
    Fixture f;
    auto window = f.window({f.a}, f.spec());
    auto where = error([&] { f.rule->apply(make<Filter>(window, f.data)); }, "_LEGACY_ERROR_TEMP_1034");
    auto having = error([&] { f.rule->apply(make<UnresolvedHaving>(window, f.data)); }, "_LEGACY_ERROR_TEMP_1034");
    check(where.parameters.at("clauseName") == "WHERE" && having.parameters.at("clauseName") == "HAVING" && where.sql_state.empty(), "clause errors before general child/resolve checks");
    auto filtered = alias(make<WindowExpression>(aggregate(f.a, yes()), f.spec()), "filtered");
    error([&] { f.rule->apply(make<Project>(Project::ProjectList{filtered}, f.data)); }, "_LEGACY_ERROR_TEMP_1030");
    auto invalid = alias(aggregate(window), "invalid");
    error([&] { f.rule->apply(make<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{invalid}, f.data)); }, "_LEGACY_ERROR_TEMP_1031");
}
} // namespace

TEST(CatalystExtractWindowExpressions, ProjectExtraction) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { project_extraction(); });
}

TEST(CatalystExtractWindowExpressions, GroupingAndNestedOutputs) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { grouping_and_nested_outputs(); });
}

TEST(CatalystExtractWindowExpressions, AggregateAndHaving) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { aggregate_and_having(); });
}

TEST(CatalystExtractWindowExpressions, Errors) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { errors(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
