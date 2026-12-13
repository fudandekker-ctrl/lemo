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
// Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// CheckAnalysis.scala checkAnalysis/checkAnalysis0/checkCollectedMetrics;
// AnalysisErrorSuite.scala limit/offset and SPARK-48871 regression cases.
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <utility>
#include "lemo/native_planning/planning_connection.hpp"
#include <limits>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> AnalysisException error(F action, const std::string &condition,
    const std::string &state, const std::map<std::string, std::string> &parameters = {}) {
    try { action(); } catch (const AnalysisException &e) {
        if (e.condition != condition) throw std::runtime_error("expected " + condition + ", got " + e.condition);
        check(e.sql_state == state, "analysis SQLSTATE");
        for (const auto &entry : parameters) if (e.parameters.at(entry.first) != entry.second)
            throw std::runtime_error(condition + ": parameter " + entry.first + " expected [" + entry.second + "], got [" + e.parameters.at(entry.first) + "]");
        return e;
    }
    throw std::runtime_error("expected analysis error: " + condition);
}
template<class F> void internal(F action, const std::string &message) {
    try { action(); } catch (const CatalystInternalError &e) {
        check(std::string(e.what()).find(message) != std::string::npos, "internal diagnostic identity"); return;
    }
    throw std::runtime_error("expected internal error: " + message);
}
auto integer(int32_t n) { return make_node<Literal>(duckdb::Value::INTEGER(n)); }
auto alias(Expr e, std::string name = "result") { return make_node<Alias>(std::move(e), std::move(name)); }
auto attribute(std::string name) { return make_node<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER); }
auto row() { return make_node<OneRowRelation>(); }
std::string quoted(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
// Pure metadata aggregate: the validator must never request aggregate buffers or execute it.
class MetadataAggregate final : public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<MetadataAggregate>;static GCArgs prepare(PlanningOwnerAccess &access,Children children){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(children))}};}
public:MetadataAggregate(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("metadata only"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("metadata only"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("metadata only"); }
    std::string node_name() const override { return "MetadataAggregate"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return make_node<MetadataAggregate>(std::move(c)); }
private:
    PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};
auto aggregate(Expr e, bool distinct = false, std::optional<Expr> filter = {}) {
    return make_node<AggregateExpression>(make_node<MetadataAggregate>(Expression::Children{e}),
        AggregateMode::Complete, distinct, std::move(filter));
}
class MetadataRandom final:public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<MetadataRandom>;static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{})};}
public:MetadataRandom(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)){}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "MetadataRandom"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return make_node<MetadataRandom>(); }
};
// Metadata-only scalar shape for GROUP BY ALL inference; no native evaluation.
class MetadataPair final : public BinaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<MetadataPair>;static GCArgs prepare(PlanningOwnerAccess &access,Ptr a,Ptr b){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{std::move(a),std::move(b)})};}
public:MetadataPair(PlanningOwnerAccess &access,GCArgs &&args)noexcept:BinaryExpression(access,std::move(args.origin),std::move(args.children)){}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "MetadataPair"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return make_node<MetadataPair>(c.at(0), c.at(1)); }
};
// Spark's SupportsNonDeterministicExpressionTestOperator analogue. The resolved
// override also lets the final gate be reached without inventing an unresolved SQL node.
class MetadataOperator final : public LeafNode, public SupportsNonDeterministicExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<std::vector<cppgc::Member<const Expression>>,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<MetadataOperator>;static GCArgs prepare(PlanningOwnerAccess &access,Expressions expressions,bool allow,bool resolved=true){auto origin=capture_origin();auto children=prepare_children(access,Children{});return {std::move(origin),std::move(children),{FieldCodec<Expressions>::store(access,std::move(expressions)),allow,resolved}};}
public:MetadataOperator(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    bool allow_non_deterministic_expression() const override { return fields_.get<1>(); }
    bool resolved() const override { return fields_.get<2>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "MetadataOperator"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const Expression>>>::read(access,fields_.get<0>()); }
    Ptr copy_with_expressions(Expressions e) const override { return make_node<MetadataOperator>(std::move(e), fields_.get<1>(), fields_.get<2>()); }
    Ptr copy_with_children(Children c) const override { check(c.empty(), "metadata leaf children"); return copy_with_expressions(expression_arguments()); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &o = static_cast<const MetadataOperator &>(p); return fields_.get<1>() == o.fields_.get<1>() && fields_.get<2>() == o.fields_.get<2>();
    }
    size_t parameter_hash() const override { return size_t(fields_.get<1>()) + 2 * size_t(fields_.get<2>()); }
private:
    PlanningFields<std::vector<cppgc::Member<const Expression>>,bool,bool> fields_;
};
class Checker final:public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    using StoredChecks=std::vector<FieldCodec<ExtendedCheck>::Stored>;
    struct GCArgs{GCBase base;std::tuple<StoredChecks> fields;};friend struct lemo::catalyst::NodeFactory<Checker>;static GCArgs prepare(PlanningOwnerAccess &access,CheckAnalysisSettings settings){return {prepare_base(access,SubqueryValidationSettings{},std::move(settings)),{StoredChecks{}}};}
public:Checker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);fields_.Trace(v);}
    std::vector<ExtendedCheck> extended_check_rules()const override{auto access=CurrentAccess::get();return FieldRead<StoredChecks>::read(access,fields_.get<0>());}void add_extended(ExtendedCheck check)const{auto access=CurrentAccess::get();fields_.get<0>().push_back(FieldCodec<ExtendedCheck>::store(access,std::move(check)));}
    using CheckAnalysis::check_trailing_comma_in_select;
protected:bool is_view(const std::vector<std::string> &)const override{throw UnsupportedAnalysisPath("no view catalog in fixture");}
private:mutable PlanningFields<StoredChecks> fields_;
};
class Calls final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Calls>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Calls(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
struct Fixture {
    duckdb::DuckDB database{nullptr};
    lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));duckdb::Connection &connection=*owner.get();
    lemo::CatalystExpressionCompiler compiler{connection, AttributeSeq({})};
    CheckAnalysisSettings settings() {
        CheckAnalysisSettings s;
        auto access=CurrentAccess::get();s.grouping_type_check=ExprUtils::GroupingTypeCheck::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &owner,const duckdb::LogicalType &type){lemo::CatalystExpressionCompiler compiler(*owner.get().get(),AttributeSeq({}));return compiler.check_grouping_type(type);});
        s.constant_evaluator=ConstantEvaluator::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<lemo::NativePlanningConnection> &owner,const Expr &e){lemo::CatalystExpressionCompiler compiler(*owner.get().get(),AttributeSeq({}));return compiler.evaluate_for_folding(e);});
        s.name_comparator=decltype(s.name_comparator)::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return duckdb::Identifier(a)==duckdb::Identifier(b);});
        // Ordering/set compatibility are deliberately unconfigured in this scope.
        return s;
    }
};
void lifecycle_and_operator_checks(Fixture &f) {
    auto checker=make_node<Checker>(f.settings());
    auto child = row();
    auto good = make_node<Project>(Project::ProjectList{alias(integer(7))}, child);
    checker->check_analysis0(good);
    check(!good->analyzed() && !child->analyzed(), "body validation alone does not mark analyzed");
    checker->check_analysis(good);
    check(good->analyzed() && child->analyzed(), "real successful body recursively marks analyzed");
    auto skipped = make_node<MetadataOperator>(LogicalPlan::Expressions{UnresolvedAttribute::quoted("skip")}, false);
    skipped->set_analyzed();
    checker->check_analysis0(skipped);
    Origin origin; origin.line = 17; origin.start_position = 8;
    auto bad = CurrentOrigin::with_origin(origin, [&] { return make_node<Filter>(integer(7), row()); });
    const auto failure = error([&] { checker->check_analysis(bad); }, "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "42K09",
        {{"sqlExpr", "\"7\""}, {"filter", "\"7\""}, {"type", "\"INTEGER\""}});
    check(failure.origin.line == 17 && failure.origin.start_position == 8, "operator root origin retained");
    check(!bad->analyzed() && !bad->child()->analyzed(), "failure marks no original nodes");
    error([&] { checker->check_analysis0(make_node<Join>(row(), row(), make_node<Inner>(), Expr(integer(7)))); },
        "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE", "42K0E", {{"joinCondition", "\"7\""}, {"conditionType", "\"INTEGER\""}});
    bad->set_analyzed();
    checker->check_analysis0(bad); // Resolved but invalid boolean condition is skipped in ordinary checks.
    auto unresolved = make_node<MetadataOperator>(LogicalPlan::Expressions{}, false, false);
    unresolved->set_analyzed();
    internal([&] { checker->check_analysis0(unresolved); }, "Found the unresolved operator");
    auto extended_calls=make_node<Calls>();auto access=CurrentAccess::get();
    checker->add_extended(CheckAnalysis::ExtendedCheck::make(access,extended_calls,[](PlanningOwnerAccess &,const PlanningBorrow<const Calls> &calls,const Plan &){calls->increment();}));
    internal([&] { checker->check_analysis0(unresolved); }, "Found the unresolved operator");
    check(extended_calls->value() == 1, "extended checks precede even analyzed final unresolved gate");
    auto pending = make_node<MetadataOperator>(LogicalPlan::Expressions{}, false, false);
    checker->add_extended(CheckAnalysis::ExtendedCheck::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Plan &){throw AnalysisException("EXTENDED_FAILURE", "42601", {}, {}, "extended");}));
    error([&] { checker->check_analysis(pending); }, "EXTENDED_FAILURE", "42601");
    check(!pending->analyzed(), "extended failure precedes unresolved gate and prevents acceptance");
}
void limits(Fixture &f) {
    auto checker=make_node<Checker>(f.settings());
    for (bool offset : {false, true}) {
        const std::string name = offset ? "offset" : "limit";
        auto plan = [&](Expr e) -> Plan { return offset ? Plan(make_node<Offset>(e, row())) : Plan(make_node<GlobalLimit>(e, row())); };
        checker->check_analysis0(plan(integer(0)));
        checker->check_analysis0(plan(integer(std::numeric_limits<int32_t>::max())));
        const auto folded = f.compiler.bind_cast(make_node<Cast>(
            make_node<Literal>(duckdb::Value::BIGINT(2)), duckdb::LogicalType::INTEGER));
        checker->check_analysis0(plan(folded)); // Native bound nonliteral expression, real folding evaluator.
        error([&] { checker->check_analysis0(plan(make_node<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL", "42K0E", {{"name", name}, {"expr", "\"NULL::INTEGER\""}});
        error([&] { checker->check_analysis0(plan(integer(-1))); }, "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE", "42K0E",
            {{"name", name}, {"expr", "\"-1\""}, {"v", "-1"}});
        error([&] { checker->check_analysis0(plan(make_node<Literal>(duckdb::Value::BIGINT(1)))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE", "42K0E", {{"name", name}, {"dataType", "\"BIGINT\""}});
        error([&] { checker->check_analysis0(plan(attribute("n"))); }, "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE", "42K0E", {{"name", name}});
    }
    auto offset = make_node<Offset>(integer(2000000000), row());
    error([&] { checker->check_analysis0(make_node<LocalLimit>(integer(1000000000), offset)); },
        "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT", "22003", {{"limit", "1000000000"}, {"offset", "2000000000"}});
    checker->check_analysis0(make_node<LocalLimit>(integer(1), make_node<Offset>(integer(2147483646), row())));
    checker->check_analysis0(make_node<Tail>(integer(1), row()));
    auto native_settings=f.settings();native_settings.native_bigint_slice_counts=true;
    auto native=make_node<Checker>(native_settings);
    auto bigint=[](int64_t n) { return make_node<Literal>(duckdb::Value::BIGINT(n)); };
    for (bool is_offset : {false,true}) {
        auto plan=[&](Expr e) -> Plan { return is_offset ? Plan(make_node<Offset>(e,row())) : Plan(Limit::apply(e,row())); };
        native->check_analysis0(plan(bigint(INT64_MAX)));
        error([&] { native->check_analysis0(plan(bigint(-1))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE","42K0E");
        native->check_analysis0(plan(make_node<Literal>(duckdb::Value(duckdb::LogicalType::BIGINT))));
        const auto rhs=make_node<Project>(Project::ProjectList{alias(bigint(2))},row());
        const auto independent=make_node<ScalarSubquery>(rhs,Expression::Children{});
        native->check_analysis0(plan(independent));
        error([&] { checker->check_analysis0(plan(independent)); },"INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE","42K0E");
        error([&] { native->check_analysis0(plan(make_node<Literal>(duckdb::Value::DOUBLE(1)))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE","42K0E");
        error([&] { native->check_analysis0(plan(attribute("dynamic_count"))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE","42K0E");
    }
    native->check_analysis0(Limit::apply(bigint(INT64_MAX),make_node<Offset>(bigint(INT64_MAX),row())));
    error([&] { native->check_analysis0(make_node<LocalLimit>(integer(1000000000),offset)); },
        "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT","22003");
    error([&] { native->check_analysis0(make_node<Tail>(bigint(1),row())); },
        "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE","42K0E");
}
void dependency_guards(Fixture &f) {
    auto missing = f.settings(); missing.constant_evaluator = {};
    auto no_evaluator=make_node<Checker>(missing);
    try { no_evaluator->check_analysis0(make_node<GlobalLimit>(integer(1), row())); throw std::runtime_error("missing evaluator accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto access=CurrentAccess::get();auto wrong = f.settings();wrong.constant_evaluator=ConstantEvaluator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::evaluated(duckdb::Value::BIGINT(1));});
    auto bad_type=make_node<Checker>(wrong);
    internal([&] { bad_type->check_analysis0(make_node<GlobalLimit>(integer(1), row())); }, "Native constant evaluation type differs");
    auto failed = f.settings();failed.constant_evaluator=ConstantEvaluator::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expr &){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native failure")));});
    auto failure=make_node<Checker>(failed);
    try { failure->check_analysis0(make_node<GlobalLimit>(integer(1), row())); throw std::logic_error("evaluation error swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "native failure", "native evaluator failure propagates"); }
}
void aggregation_and_reference_priority(Fixture &f) {
    auto checker=make_node<Checker>(f.settings());
    auto a = attribute("a"), b = attribute("b");
    auto source = make_node<LocalRelation>(LogicalPlan::Attributes{a, b});
    checker->check_analysis0(make_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a, alias(aggregate(b))}, source));
    error([&] { checker->check_analysis0(make_node<Aggregate>(Expression::Children{}, Aggregate::AggregateList{a}, source)); },
        "MISSING_GROUP_BY", "42803");
    error([&] { checker->check_analysis0(make_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{b}, source)); },
        "MISSING_AGGREGATION", "42803", {{"expression", quoted(*b)}});
    auto agg = aggregate(a);
    error([&] { checker->check_analysis0(make_node<Aggregate>(Expression::Children{agg}, Aggregate::AggregateList{alias(integer(1))}, source)); },
        "GROUP_BY_AGGREGATE", "42903", {{"sqlExpr", agg->sql()}});
    auto absent = attribute("absent");
    error([&] { checker->check_analysis0(make_node<Aggregate>(Expression::Children{UnresolvedAttribute::quoted("ALL")},
        Aggregate::AggregateList{alias(make_node<MetadataPair>(a, aggregate(a)))}, source)); },
        "UNRESOLVED_ALL_IN_GROUP_BY", "42803"); // Inference helper precedes unresolved ALL attribute.
    error([&] { checker->check_analysis0(make_node<Aggregate>(Expression::Children{}, Aggregate::AggregateList{absent}, source)); },
        "MISSING_GROUP_BY", "42803"); // Aggregate semantic error precedes generic missingInput.
    Origin location; location.line = 4;
    auto unresolved = CurrentOrigin::with_origin(location, [] { return UnresolvedAttribute::quoted("aa"); });
    const auto e = error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{unresolved}, source)); },
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703", {{"objectName", "`aa`"}});
    check(e.origin.line == 4 && e.parameters.at("proposal").find("`a`") != std::string::npos, "unresolved suggestions and expression origin");
    error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{UnresolvedAttribute::quoted("missing")}, row())); },
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", "42703");
    auto grouping = alias(make_node<Grouping>(a));
    error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{grouping, unresolved}, source)); },
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703");
    error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{grouping}, source)); },
        "UNSUPPORTED_GROUPING_EXPRESSION", "42K0E");
    auto unresolved_child = make_node<Project>(Project::ProjectList{UnresolvedAttribute::quoted("missing")}, row());
    error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{alias(integer(1)), alias(UnresolvedAttribute::quoted("FROM"))}, unresolved_child)); },
        "TRAILING_COMMA_IN_SELECT", "42601"); // Top-down parser diagnostic precedes child failure.
    const auto single_from = make_node<Project>(Project::ProjectList{alias(UnresolvedAttribute::quoted("FROM"))}, row());
    checker->check_trailing_comma_in_select(single_from);
    error([&] { checker->check_trailing_comma_in_select(single_from, true); }, "TRAILING_COMMA_IN_SELECT", "42601");
    for (const std::string name : {"a", "absent"}) {
        auto missing = attribute(name);
        const auto condition = name == "a" ? "RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION" : "RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT";
        auto failure = error([&] { checker->check_analysis0(make_node<Project>(Project::ProjectList{missing}, source)); },
            std::string("MISSING_ATTRIBUTES.") + condition, "XX000", {{"missingAttributes", quoted(*missing)}});
        check((failure.parameters.count("operation") != 0) == (name == "a"), "same-name missingInput category and operation field");
    }
    internal([&] { checker->check_analysis0(make_node<Join>(source, source, make_node<Inner>())); }, "conflicting references in Join");
    error([&] { checker->check_analysis0(make_node<Unpivot>(Unpivot::NamedList{a}, Unpivot::Values{},
        std::nullopt, "variable", std::vector<std::string>{"value"}, source)); }, "UNPIVOT_REQUIRES_VALUE_COLUMNS", "42K0A");
    error([&] { checker->check_analysis0(make_node<Unpivot>(Unpivot::NamedList{a}, Unpivot::Values{{b}},
        std::nullopt, "variable", std::vector<std::string>{"first", "second"}, source)); },
        "UNPIVOT_VALUE_SIZE_MISMATCH", "428C4", {{"names", "2"}});
}
void metrics_and_nondeterminism(Fixture &f) {
    auto checker=make_node<Checker>(f.settings());
    auto a = attribute("a");
    auto source = make_node<LocalRelation>(LogicalPlan::Attributes{a});
    auto metric = [&](std::string name, Expr expression, int64_t id, Plan child) {
        return make_node<CollectMetrics>(std::move(name), CollectMetrics::Metrics{alias(expression)}, std::move(child), id);
    };
    error([&] { checker->check_analysis0(metric("", aggregate(a), 1, source)); }, "INVALID_OBSERVED_METRICS.MISSING_NAME", "42K0E");
    error([&] { checker->check_analysis0(metric("m", a, 1, source)); }, "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE", "42K0E");
    auto random = make_node<MetadataRandom>();
    auto frame = make_node<SpecifiedWindowFrame>(RowFrame, make_node<UnboundedPreceding>(), make_node<CurrentRow>());
    auto spec = make_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, frame);
    error([&] { checker->check_analysis0(metric("m", make_node<WindowExpression>(aggregate(a), spec), 1, source)); },
        "INVALID_OBSERVED_METRICS.WINDOW_EXPRESSIONS_UNSUPPORTED", "42K0E");
    error([&] { checker->check_analysis0(metric("m", random, 1, source)); }, "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC", "42K0E");
    checker->check_analysis0(metric("m", aggregate(random), 1, source));
    error([&] { checker->check_analysis0(metric("m", aggregate(a, true), 1, source)); }, "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_DISTINCT_UNSUPPORTED", "42K0E");
    error([&] { checker->check_analysis0(metric("m", aggregate(a, false, Expr(Literal::true_literal())), 1, source)); }, "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_FILTER_UNSUPPORTED", "42K0E");
    error([&] { checker->check_analysis0(metric("m", aggregate(aggregate(a)), 1, source)); }, "INVALID_OBSERVED_METRICS.NESTED_AGGREGATES_UNSUPPORTED", "42K0E");
    checker->check_analysis0(metric("m", integer(1), 1, metric("m", integer(2), 1, source)));
    error([&] { checker->check_analysis0(metric("m", integer(1), 2, metric("m", integer(2), 1, source))); },
        "DUPLICATED_METRICS_NAME", "42710", {{"metricName", "m"}});
    auto subquery = make_node<ScalarSubquery>(metric("m", integer(1), 3, source));
    auto host = make_node<Project>(Project::ProjectList{alias(subquery)}, metric("m", integer(1), 1, source));
    error([&] { checker->check_analysis0(host); }, "DUPLICATED_METRICS_NAME", "42710", {{"metricName", "m"}});
    checker->check_analysis0(make_node<MetadataOperator>(LogicalPlan::Expressions{random}, true));
    error([&] { checker->check_analysis0(make_node<MetadataOperator>(LogicalPlan::Expressions{random}, false)); },
        "INVALID_NON_DETERMINISTIC_EXPRESSIONS", "42K0E", {{"sqlExprs", quoted(*random)}});
}
} // namespace

TEST(CatalystCheckAnalysisBody, LifecycleAndOperatorChecks) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        lifecycle_and_operator_checks(fixture);
    });
}

TEST(CatalystCheckAnalysisBody, Limits) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        limits(fixture);
    });
}

TEST(CatalystCheckAnalysisBody, DependencyGuards) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        dependency_guards(fixture);
    });
}

TEST(CatalystCheckAnalysisBody, AggregationAndReferencePriority) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        aggregation_and_reference_priority(fixture);
    });
}

TEST(CatalystCheckAnalysisBody, MetricsAndNondeterminism) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        Fixture fixture;
        metrics_and_nondeterminism(fixture);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
