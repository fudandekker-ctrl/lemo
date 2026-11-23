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
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/grouping.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/unpivot.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
namespace {
using namespace cspark::catalyst;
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
auto integer(int32_t n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
auto alias(Expr e, std::string name = "result") { return std::make_shared<Alias>(std::move(e), std::move(name)); }
auto attribute(std::string name) { return std::make_shared<AttributeReference>(std::move(name), duckdb::LogicalType::INTEGER); }
auto row() { return std::make_shared<OneRowRelation>(); }
std::string quoted(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
// Pure metadata aggregate: the validator must never request aggregate buffers or execute it.
class MetadataAggregate final : public AggregateFunction {
public:
    explicit MetadataAggregate(Children children) : children_(std::move(children)) {}
    const Children &children() const override { return children_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("metadata only"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("metadata only"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("metadata only"); }
    std::string node_name() const override { return "MetadataAggregate"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<MetadataAggregate>(std::move(c)); }
private:
    const Children children_;
};
auto aggregate(Expr e, bool distinct = false, std::optional<Expr> filter = {}) {
    return std::make_shared<AggregateExpression>(std::make_shared<MetadataAggregate>(Expression::Children{e}),
        AggregateMode::Complete, distinct, std::move(filter));
}
class MetadataRandom final : public NondeterministicExpression<LeafExpression> {
public:
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return false; }
    std::string node_name() const override { return "MetadataRandom"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<MetadataRandom>(); }
};
// Metadata-only scalar shape for GROUP BY ALL inference; no native evaluation.
class MetadataPair final : public BinaryExpression {
public:
    MetadataPair(Ptr a, Ptr b) : BinaryExpression(std::move(a), std::move(b)) {}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "MetadataPair"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children c) const override { return std::make_shared<MetadataPair>(c.at(0), c.at(1)); }
};
// Spark's SupportsNonDeterministicExpressionTestOperator analogue. The resolved
// override also lets the final gate be reached without inventing an unresolved SQL node.
class MetadataOperator final : public LeafNode, public SupportsNonDeterministicExpression {
public:
    MetadataOperator(Expressions expressions, bool allow, bool resolved = true)
        : expressions_(std::move(expressions)), allow_(allow), resolved_(resolved) {}
    bool allow_non_deterministic_expression() const override { return allow_; }
    bool resolved() const override { return resolved_; }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "MetadataOperator"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return expressions_; }
    Ptr copy_with_expressions(Expressions e) const override { return std::make_shared<MetadataOperator>(std::move(e), allow_, resolved_); }
    Ptr copy_with_children(Children c) const override { check(c.empty(), "metadata leaf children"); return copy_with_expressions(expressions_); }
    bool same_parameters(const LogicalPlan &p) const override {
        const auto &o = static_cast<const MetadataOperator &>(p); return allow_ == o.allow_ && resolved_ == o.resolved_;
    }
    size_t parameter_hash() const override { return size_t(allow_) + 2 * size_t(resolved_); }
private:
    const Expressions expressions_;
    const bool allow_, resolved_;
};
class Checker final : public CheckAnalysis {
public:
    explicit Checker(CheckAnalysisSettings settings) : CheckAnalysis({}, std::move(settings)) {}
    std::vector<ExtendedCheck> extended_check_rules() const override { return extended; }
    std::vector<ExtendedCheck> extended;
    using CheckAnalysis::check_trailing_comma_in_select;
protected:
    bool is_view(const std::vector<std::string> &) const override { throw UnsupportedAnalysisPath("no view catalog in fixture"); }
};
struct Fixture {
    duckdb::DuckDB database{nullptr};
    duckdb::Connection connection{database};
    cspark::CatalystExpressionCompiler compiler{connection, AttributeSeq({})};
    CheckAnalysisSettings settings() {
        CheckAnalysisSettings s;
        s.grouping_type_check = [this](const auto &type) { return compiler.check_grouping_type(type); };
        s.constant_evaluator = [this](const auto &e) { return compiler.evaluate_for_folding(e); };
        s.name_comparator = [](const std::string &a, const std::string &b) { return duckdb::Identifier(a) == duckdb::Identifier(b); };
        // Ordering/set compatibility are deliberately unconfigured in this scope.
        return s;
    }
};
void lifecycle_and_operator_checks(Fixture &f) {
    Checker checker(f.settings());
    auto child = row();
    auto good = std::make_shared<Project>(Project::ProjectList{alias(integer(7))}, child);
    checker.check_analysis0(good);
    check(!good->analyzed() && !child->analyzed(), "body validation alone does not mark analyzed");
    checker.check_analysis(good);
    check(good->analyzed() && child->analyzed(), "real successful body recursively marks analyzed");
    auto skipped = std::make_shared<MetadataOperator>(LogicalPlan::Expressions{UnresolvedAttribute::quoted("skip")}, false);
    skipped->set_analyzed();
    checker.check_analysis0(skipped);
    Origin origin; origin.line = 17; origin.start_position = 8;
    auto bad = CurrentOrigin::with_origin(origin, [&] { return std::make_shared<Filter>(integer(7), row()); });
    const auto failure = error([&] { checker.check_analysis(bad); }, "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "42K09",
        {{"sqlExpr", "\"7\""}, {"filter", "\"7\""}, {"type", "\"INTEGER\""}});
    check(failure.origin.line == 17 && failure.origin.start_position == 8, "operator root origin retained");
    check(!bad->analyzed() && !bad->child()->analyzed(), "failure marks no original nodes");
    error([&] { checker.check_analysis0(std::make_shared<Join>(row(), row(), std::make_shared<Inner>(), Expr(integer(7)))); },
        "JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE", "42K0E", {{"joinCondition", "\"7\""}, {"conditionType", "\"INTEGER\""}});
    bad->set_analyzed();
    checker.check_analysis0(bad); // Resolved but invalid boolean condition is skipped in ordinary checks.
    auto unresolved = std::make_shared<MetadataOperator>(LogicalPlan::Expressions{}, false, false);
    unresolved->set_analyzed();
    internal([&] { checker.check_analysis0(unresolved); }, "Found the unresolved operator");
    int extended_calls = 0;
    checker.extended.push_back([&](const Plan &) { ++extended_calls; });
    internal([&] { checker.check_analysis0(unresolved); }, "Found the unresolved operator");
    check(extended_calls == 1, "extended checks precede even analyzed final unresolved gate");
    auto pending = std::make_shared<MetadataOperator>(LogicalPlan::Expressions{}, false, false);
    checker.extended.push_back([](const Plan &) { throw AnalysisException("EXTENDED_FAILURE", "42601", {}, {}, "extended"); });
    error([&] { checker.check_analysis(pending); }, "EXTENDED_FAILURE", "42601");
    check(!pending->analyzed(), "extended failure precedes unresolved gate and prevents acceptance");
}
void limits(Fixture &f) {
    Checker checker(f.settings());
    for (bool offset : {false, true}) {
        const std::string name = offset ? "offset" : "limit";
        auto plan = [&](Expr e) -> Plan { return offset ? Plan(std::make_shared<Offset>(e, row())) : Plan(std::make_shared<GlobalLimit>(e, row())); };
        checker.check_analysis0(plan(integer(0)));
        checker.check_analysis0(plan(integer(std::numeric_limits<int32_t>::max())));
        const auto folded = f.compiler.bind_cast(std::make_shared<Cast>(
            std::make_shared<Literal>(duckdb::Value::BIGINT(2)), duckdb::LogicalType::INTEGER));
        checker.check_analysis0(plan(folded)); // Native bound nonliteral expression, real folding evaluator.
        error([&] { checker.check_analysis0(plan(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.IS_NULL", "42K0E", {{"name", name}, {"expr", "\"NULL::INTEGER\""}});
        error([&] { checker.check_analysis0(plan(integer(-1))); }, "INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE", "42K0E",
            {{"name", name}, {"expr", "\"-1\""}, {"v", "-1"}});
        error([&] { checker.check_analysis0(plan(std::make_shared<Literal>(duckdb::Value::BIGINT(1)))); },
            "INVALID_LIMIT_LIKE_EXPRESSION.DATA_TYPE", "42K0E", {{"name", name}, {"dataType", "\"BIGINT\""}});
        error([&] { checker.check_analysis0(plan(attribute("n"))); }, "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE", "42K0E", {{"name", name}});
    }
    auto offset = std::make_shared<Offset>(integer(2000000000), row());
    error([&] { checker.check_analysis0(std::make_shared<LocalLimit>(integer(1000000000), offset)); },
        "SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT", "22003", {{"limit", "1000000000"}, {"offset", "2000000000"}});
    checker.check_analysis0(std::make_shared<LocalLimit>(integer(1), std::make_shared<Offset>(integer(2147483646), row())));
    checker.check_analysis0(std::make_shared<Tail>(integer(1), row()));
}
void dependency_guards(Fixture &f) {
    auto missing = f.settings(); missing.constant_evaluator = {};
    Checker no_evaluator(missing);
    try { no_evaluator.check_analysis0(std::make_shared<GlobalLimit>(integer(1), row())); throw std::runtime_error("missing evaluator accepted"); }
    catch (const UnsupportedAnalysisPath &) {}
    auto wrong = f.settings(); wrong.constant_evaluator = [](const Expr &) { return ConstantEvaluation::evaluated(duckdb::Value::BIGINT(1)); };
    Checker bad_type(wrong);
    internal([&] { bad_type.check_analysis0(std::make_shared<GlobalLimit>(integer(1), row())); }, "Native constant evaluation type differs");
    auto failed = f.settings(); failed.constant_evaluator = [](const Expr &) { return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native failure"))); };
    Checker failure(failed);
    try { failure.check_analysis0(std::make_shared<GlobalLimit>(integer(1), row())); throw std::logic_error("evaluation error swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "native failure", "native evaluator failure propagates"); }
}
void aggregation_and_reference_priority(Fixture &f) {
    Checker checker(f.settings());
    auto a = attribute("a"), b = attribute("b");
    auto source = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a, b});
    checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a, alias(aggregate(b))}, source));
    error([&] { checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{a}, source)); },
        "MISSING_GROUP_BY", "42803");
    error([&] { checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{b}, source)); },
        "MISSING_AGGREGATION", "42803", {{"expression", quoted(*b)}});
    auto agg = aggregate(a);
    error([&] { checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{agg}, Aggregate::AggregateList{alias(integer(1))}, source)); },
        "GROUP_BY_AGGREGATE", "42903", {{"sqlExpr", agg->sql()}});
    auto absent = attribute("absent");
    error([&] { checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{UnresolvedAttribute::quoted("ALL")},
        Aggregate::AggregateList{alias(std::make_shared<MetadataPair>(a, aggregate(a)))}, source)); },
        "UNRESOLVED_ALL_IN_GROUP_BY", "42803"); // Inference helper precedes unresolved ALL attribute.
    error([&] { checker.check_analysis0(std::make_shared<Aggregate>(Expression::Children{}, Aggregate::AggregateList{absent}, source)); },
        "MISSING_GROUP_BY", "42803"); // Aggregate semantic error precedes generic missingInput.
    Origin location; location.line = 4;
    auto unresolved = CurrentOrigin::with_origin(location, [] { return UnresolvedAttribute::quoted("aa"); });
    const auto e = error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{unresolved}, source)); },
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703", {{"objectName", "`aa`"}});
    check(e.origin.line == 4 && e.parameters.at("proposal").find("`a`") != std::string::npos, "unresolved suggestions and expression origin");
    error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{UnresolvedAttribute::quoted("missing")}, row())); },
        "UNRESOLVED_COLUMN.WITHOUT_SUGGESTION", "42703");
    auto grouping = alias(std::make_shared<Grouping>(a));
    error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{grouping, unresolved}, source)); },
        "UNRESOLVED_COLUMN.WITH_SUGGESTION", "42703");
    error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{grouping}, source)); },
        "UNSUPPORTED_GROUPING_EXPRESSION", "42K0E");
    auto unresolved_child = std::make_shared<Project>(Project::ProjectList{UnresolvedAttribute::quoted("missing")}, row());
    error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{alias(integer(1)), alias(UnresolvedAttribute::quoted("FROM"))}, unresolved_child)); },
        "TRAILING_COMMA_IN_SELECT", "42601"); // Top-down parser diagnostic precedes child failure.
    const auto single_from = std::make_shared<Project>(Project::ProjectList{alias(UnresolvedAttribute::quoted("FROM"))}, row());
    checker.check_trailing_comma_in_select(single_from);
    error([&] { checker.check_trailing_comma_in_select(single_from, true); }, "TRAILING_COMMA_IN_SELECT", "42601");
    for (const std::string name : {"a", "absent"}) {
        auto missing = attribute(name);
        const auto condition = name == "a" ? "RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION" : "RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT";
        auto failure = error([&] { checker.check_analysis0(std::make_shared<Project>(Project::ProjectList{missing}, source)); },
            std::string("MISSING_ATTRIBUTES.") + condition, "XX000", {{"missingAttributes", quoted(*missing)}});
        check((failure.parameters.count("operation") != 0) == (name == "a"), "same-name missingInput category and operation field");
    }
    internal([&] { checker.check_analysis0(std::make_shared<Join>(source, source, std::make_shared<Inner>())); }, "conflicting references in Join");
    error([&] { checker.check_analysis0(std::make_shared<Unpivot>(Unpivot::NamedList{a}, Unpivot::Values{},
        std::nullopt, "variable", std::vector<std::string>{"value"}, source)); }, "UNPIVOT_REQUIRES_VALUE_COLUMNS", "42K0A");
    error([&] { checker.check_analysis0(std::make_shared<Unpivot>(Unpivot::NamedList{a}, Unpivot::Values{{b}},
        std::nullopt, "variable", std::vector<std::string>{"first", "second"}, source)); },
        "UNPIVOT_VALUE_SIZE_MISMATCH", "428C4", {{"names", "2"}});
}
void metrics_and_nondeterminism(Fixture &f) {
    Checker checker(f.settings());
    auto a = attribute("a");
    auto source = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto metric = [&](std::string name, Expr expression, int64_t id, Plan child) {
        return std::make_shared<CollectMetrics>(std::move(name), CollectMetrics::Metrics{alias(expression)}, std::move(child), id);
    };
    error([&] { checker.check_analysis0(metric("", aggregate(a), 1, source)); }, "INVALID_OBSERVED_METRICS.MISSING_NAME", "42K0E");
    error([&] { checker.check_analysis0(metric("m", a, 1, source)); }, "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE", "42K0E");
    auto random = std::make_shared<MetadataRandom>();
    auto frame = std::make_shared<SpecifiedWindowFrame>(RowFrame, std::make_shared<UnboundedPreceding>(), std::make_shared<CurrentRow>());
    auto spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, frame);
    error([&] { checker.check_analysis0(metric("m", std::make_shared<WindowExpression>(aggregate(a), spec), 1, source)); },
        "INVALID_OBSERVED_METRICS.WINDOW_EXPRESSIONS_UNSUPPORTED", "42K0E");
    error([&] { checker.check_analysis0(metric("m", random, 1, source)); }, "INVALID_OBSERVED_METRICS.NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC", "42K0E");
    checker.check_analysis0(metric("m", aggregate(random), 1, source));
    error([&] { checker.check_analysis0(metric("m", aggregate(a, true), 1, source)); }, "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_DISTINCT_UNSUPPORTED", "42K0E");
    error([&] { checker.check_analysis0(metric("m", aggregate(a, false, Expr(Literal::true_literal())), 1, source)); }, "INVALID_OBSERVED_METRICS.AGGREGATE_EXPRESSION_WITH_FILTER_UNSUPPORTED", "42K0E");
    error([&] { checker.check_analysis0(metric("m", aggregate(aggregate(a)), 1, source)); }, "INVALID_OBSERVED_METRICS.NESTED_AGGREGATES_UNSUPPORTED", "42K0E");
    checker.check_analysis0(metric("m", integer(1), 1, metric("m", integer(2), 1, source)));
    error([&] { checker.check_analysis0(metric("m", integer(1), 2, metric("m", integer(2), 1, source))); },
        "DUPLICATED_METRICS_NAME", "42710", {{"metricName", "m"}});
    auto subquery = std::make_shared<ScalarSubquery>(metric("m", integer(1), 3, source));
    auto host = std::make_shared<Project>(Project::ProjectList{alias(subquery)}, metric("m", integer(1), 1, source));
    error([&] { checker.check_analysis0(host); }, "DUPLICATED_METRICS_NAME", "42710", {{"metricName", "m"}});
    checker.check_analysis0(std::make_shared<MetadataOperator>(LogicalPlan::Expressions{random}, true));
    error([&] { checker.check_analysis0(std::make_shared<MetadataOperator>(LogicalPlan::Expressions{random}, false)); },
        "INVALID_NON_DETERMINISTIC_EXPRESSIONS", "42K0E", {{"sqlExprs", quoted(*random)}});
}
} // namespace
int main() {
    try {
        Fixture fixture;
        lifecycle_and_operator_checks(fixture);
        limits(fixture);
        dependency_guards(fixture);
        aggregation_and_reference_priority(fixture);
        metrics_and_nondeterminism(fixture);
        std::cout << "CheckAnalysis ordered body contracts passed\n";
        return 0;
    } catch (const std::exception &e) {
        std::cerr << e.what() << '\n'; return 1;
    }
}
