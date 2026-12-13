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
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/parameter.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/plans/logical/as_of_join.hpp"
#include "lemo/catalyst/analysis/resolve_with_cte.hpp"
#include "lemo/catalyst/analysis/resolve_references_in_aggregate.hpp"
#include "lemo/common/compilation_diagnostic_scope.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/star.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/util/string_utils.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/runtime_replaceable.hpp"
#include "lemo/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/window_functions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/relation_time_travel.hpp"
#include "lemo/catalyst/plans/logical/hint_nodes.hpp"
#include "lemo/catalyst/plans/logical/plan_helper.hpp"
#include "lemo/catalyst/plans/logical/unpivot.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include <limits>
#include <cctype>
#include <unordered_map>
namespace lemo::catalyst {
namespace {
using Expr = Expression::Ptr;
using Plan = LogicalPlan::Ptr;
std::string sql_expr(const Expression &e) { return AnyTreeNode::quote_json(e.sql()); }
std::string sql_type(const duckdb::LogicalType &t) { return AnyTreeNode::quote_json(t.ToString()); }
[[noreturn]] void fail(const std::string &condition, const std::string &state,
    std::map<std::string, std::string> parameters, const Origin &origin) {
    throw AnalysisException(condition, state, std::move(parameters), origin, condition);
}
template<class Range, class Render> std::string joined(const Range &values, Render render, const std::string &sep = ", ") {
    std::string result; bool first = true;
    for (const auto &v : values) { if (!first) result += sep; first = false; result += render(v); }
    return result;
}
template<class Range> std::string expressions_sql(const Range &values, bool quoted = true) {
    return joined(values, [&](const auto &e) { return quoted ? sql_expr(*e) : e->sql(); });
}
void unresolved_attribute(const Plan &p, const Attribute &a, const std::string &category) {
    std::vector<std::vector<std::string>> candidates;
    const auto inputs = p->input_set();
    for (const auto &attr : inputs.iterator()) { auto parts = attr->qualifier(); parts.push_back(attr->name()); candidates.push_back(std::move(parts)); }
    auto proposals = StringUtils::order_suggested_identifiers_by_similarity(a.sql(), candidates);
    if (proposals.size() > 5) proposals.resize(5);
    std::map<std::string, std::string> params{{"objectName", quote_resolution_name(AttributeNameParser::parse_attribute_name(a.sql()))}};
    if (!proposals.empty()) params.emplace("proposal", joined(proposals, [](const auto &s) {
        return quote_resolution_name(AttributeNameParser::parse_attribute_name(s));
    }));
    fail(category + (proposals.empty() ? ".WITHOUT_SUGGESTION" : ".WITH_SUGGESTION"), "42703", std::move(params), a.origin());
}
void check_unspecified_window(const Expression::Children &expressions) {
    for (const auto &root : expressions) root->foreach([](const Expr &e) {
        if (const auto *w = dynamic_cast<const UnresolvedWindowExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            throw QueryCompilationErrors::window_specification_not_defined_error(w->window_spec().name);
    });
}
void check_metric(const Expr &root, const Expr &e, bool seen_aggregate = false) {
    const auto reject = [&](const std::string &reason) {
        fail("INVALID_OBSERVED_METRICS." + reason, "42K0E", {{"expr", sql_expr(*root)}}, e->origin());
    };
    if (dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) reject("WINDOW_EXPRESSIONS_UNSUPPORTED");
    if (const auto *a = dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        if (seen_aggregate) reject("NESTED_AGGREGATES_UNSUPPORTED");
        if (a->is_distinct()) reject("AGGREGATE_EXPRESSION_WITH_DISTINCT_UNSUPPORTED");
        if (a->filter()) reject("AGGREGATE_EXPRESSION_WITH_FILTER_UNSUPPORTED");
    }
    if (dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const AggregateFunction *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        for (const auto &c : e->children()) check_metric(root, c, true);
    } else if (dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !seen_aggregate) reject("NON_AGGREGATE_FUNC_ARG_IS_ATTRIBUTE");
    else if (const auto *a = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check_metric(root, a->child(), seen_aggregate);
    else if (!e->deterministic() && !seen_aggregate) reject("NON_AGGREGATE_FUNC_ARG_IS_NON_DETERMINISTIC");
    else for (const auto &c : e->children()) check_metric(root, c, seen_aggregate);
}
bool allows_nondeterminism(const Plan &p) {
    if (const auto *allow = dynamic_cast<const SupportsNonDeterministicExpression *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); allow && allow->allow_non_deterministic_expression()) return true;
    return dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const CollectMetrics *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const Expand *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const Generate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const CreateVariable *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) ||
        dynamic_cast<const LateralJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
}
std::string ordinal(size_t index) {
    if (index == 0) return "first";
    if (index == 1) return "second";
    if (index == 2) return "third";
    return std::to_string(index + 1) + "th";
}
}
void CheckAnalysis::fail_non_boolean_filter(const Filter &filter) {
    const auto condition = filter.condition();
    fail("DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN", "42K09",
        {{"sqlExpr", expressions_sql(filter.expressions())}, {"filter", sql_expr(*condition)},
         {"type", sql_type(condition->data_type())}}, filter.origin());
}
void CheckAnalysis::check_trailing_comma_in_select(const Plan &p, bool star_removed) {
    std::vector<PlanningBorrow<const NamedExpression>> values;
    if (const auto *proj = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) values = proj->project_list().to_vector();
    else if (const auto *agg = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) values = agg->aggregate_expressions();
    if (values.empty()) return;
    const auto *alias = dynamic_cast<const Alias *>(&*values.back());
    const auto *attr = alias ? dynamic_cast<const UnresolvedAttribute *>([&] { const auto planning_checked_borrow = alias->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) : nullptr;
    if (!attr || attr->name_parts().size() != 1) return;
    auto name = attr->name_parts().front();
    std::transform(name.begin(), name.end(), name.begin(), [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
    if (name == "FROM" && (values.size() > 1 || star_removed) && p->exists([](const Plan &node) { return dynamic_cast<const OneRowRelation *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; }))
        fail("TRAILING_COMMA_IN_SELECT", "42601", {}, values.back()->origin());
}
Expression::Children CheckAnalysis::get_all_expressions(const Plan &plan) {
    if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = plan; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
        const auto aggregates = a->aggregate_expressions();
        const auto grouping = a->grouping_expressions();
        Expression::Children result(aggregates.begin(), aggregates.end());
        result.insert(result.end(), grouping.begin(), grouping.end()); return result;
    }
    return plan->expressions().to_vector();
}
duckdb::Value CheckAnalysis::evaluate_constant(const Expr &e) const {
    if (!checks_value().constant_evaluator) throw UnsupportedAnalysisPath("CheckAnalysis native constant evaluator unavailable");
    const auto result = checks_value().constant_evaluator(e);
    if (const auto error = result.error()) std::rethrow_exception(error);
    if (!result.value()) throw UnsupportedAnalysisPath("CheckAnalysis native constant evaluation unavailable for expression");
    if (!result.value()->type().EqualsIncludingCollation(e->data_type())) throw CatalystInternalError("Native constant evaluation type differs from expression", e->origin());
    return *result.value();
}
void CheckAnalysis::check_limit_like_clause(const std::string &name, const Expr &e) const {
    const auto reject = [&](const std::string &suffix, std::map<std::string, std::string> extra = {}) {
        extra.emplace("name", name); extra.emplace("expr", sql_expr(*e));
        fail("INVALID_LIMIT_LIKE_EXPRESSION." + suffix, "42K0E", std::move(extra), e->origin());
    };
    const bool native_bigint = name != "tail" && checks_value().native_bigint_slice_counts &&
        e->data_type() == duckdb::LogicalType::BIGINT;
    if (native_bigint) {
        // Native LIMIT/OFFSET are initialization expressions, not row values.
        // An uncorrelated ScalarSubquery owns its own inner scope; captures
        // exposed by its outerAttrs remain forbidden at the count boundary.
        if (!e->references().empty() || e->exists([](const Expr &part) {
            auto access=CurrentAccess::get();
            if (access.cast<const OuterReference>(part) || access.cast<const AggregateExpression>(part) || access.cast<const WindowExpression>(part)) return true;
            const auto subquery=access.cast<const SubqueryExpression<LogicalPlan>>(part);
            return subquery && !subquery->outer_attrs().empty();
        })) reject("IS_UNFOLDABLE");
        if (!e->foldable()) return;
    } else if (!e->foldable()) reject("IS_UNFOLDABLE");
    if (e->data_type() != duckdb::LogicalType::INTEGER && !native_bigint) reject("DATA_TYPE", {{"dataType", sql_type(e->data_type())}});
    const auto value = evaluate_constant(e);
    if (value.IsNull()) {if(native_bigint)return;reject("IS_NULL");}
    if ((native_bigint ? value.GetValue<int64_t>() : value.GetValue<int32_t>()) < 0) reject("IS_NEGATIVE", {{"v", value.ToSQLString()}});
}
void CheckAnalysis::fail_type_check(const Expr &e, const TypeCheckResult &result) const {
    auto params = result.parameters;
    if (result.kind == TypeCheckResult::Kind::InvalidFormat) {
        e->set_tag_value(invalid_format_error, true);
        fail("INVALID_FORMAT." + result.message, "42601", std::move(params), e->origin());
    }
    e->set_tag_value(data_type_mismatch_error, true);
    params.emplace("sqlExpr", sql_expr(*e));
    if (result.kind == TypeCheckResult::Kind::DataTypeMismatch)
        fail("DATATYPE_MISMATCH." + result.message, "42K09", std::move(params), e->origin());
    // Spark ANSI-only hint reprobe needs a complete legacy coercion batch. The
    // backend currently has one DuckDB coercion authority: no speculative hint.
    params.emplace("msg", result.message); params.emplace("hint", "");
    fail("DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT", "42K09", std::move(params), e->origin());
}
void CheckAnalysis::check_collected_metrics(const Plan &plan) {
    std::unordered_map<std::string, int64_t> names;
    std::function<void(const Plan &)> check = [&](const Plan &p) {
        p->foreach([&](const Plan &node) {
            if (const auto *m = dynamic_cast<const CollectMetrics *>([&] { const auto planning_checked_borrow = node; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                auto entry = names.emplace(m->name(), m->dataframe_id());
                if (!entry.second && entry.first->second != m->dataframe_id())
                    fail("DUPLICATED_METRICS_NAME", "42710", {{"metricName", m->name()}}, CurrentOrigin::get());
            }
            for (const auto &e : node->expressions()) e->foreach([&](const Expr &v) {
                if (const auto *s = dynamic_cast<const SubqueryExpression<LogicalPlan> *>([&] { const auto planning_checked_borrow = v; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check(s->plan());
            });
        });
    }; check(plan);
}
void CheckAnalysis::check_analysis0(const Plan &plan) const {
    if (!plan) throw std::invalid_argument("null CheckAnalysis plan");
    plan->foreach([&](const Plan &p) {
        check_trailing_comma_in_select(p);
        if (const auto *loop = dynamic_cast<const UnionLoop *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) ResolveWithCTE::check_if_self_reference_is_placed_correctly(p, loop->id());
    });
    plan->foreach_up([&](const Plan &p) {
        if (p->analyzed()) return;
        if (const auto *u = dynamic_cast<const UnresolvedNamespace *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            fail("SCHEMA_NOT_FOUND", "42704", {{"schemaName", quote_resolution_name(u->multipart_identifier())}}, p->origin());
        if (const auto *u = dynamic_cast<const UnresolvedRelation *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
            fail("TABLE_OR_VIEW_NOT_FOUND", "42P01", {{"relationName", quote_resolution_name(u->multipart_identifier())}}, p->origin());
        if (const auto *u = dynamic_cast<const UnresolvedFunctionName *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto &manager=catalog_manager();
            if(!manager)throw UnsupportedAnalysisPath("CheckAnalysis CatalogManager unavailable");
            auto catalog_path=manager->current_catalog()->name();
            for(const auto &part:manager->current_namespace())catalog_path+='.'+part;
            throw QueryCompilationErrors::unresolved_routine_error(u->multipart_identifier(),
                {"system.builtin","system.session",catalog_path},u->origin());
        }
        if (const auto *u = dynamic_cast<const UnresolvedHint *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) throw CatalystInternalError("Hint not found: " + quote_resolution_name({u->name()}), p->origin());
        // Source downward prechecks precede all ordinary upward expression checks.
        for (const auto &root : p->expressions()) root->foreach([&](const Expr &e) {
            if (const auto *hof = dynamic_cast<const HigherOrderFunction *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                const auto args = hof->arguments();
                if (std::any_of(args.begin(), args.end(), [](const Expr &a) { return dynamic_cast<const LambdaFunction *>([&] { const auto planning_checked_borrow = a; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); }))
                    fail("INVALID_LAMBDA_FUNCTION_CALL.PARAMETER_DOES_NOT_ACCEPT_LAMBDA_FUNCTION", "42K0D", {}, e->origin());
                if (hof->arguments_resolved() && hof->check_argument_data_types().is_failure()) fail_type_check(e, hof->check_argument_data_types());
            }
            if (const auto *m = dynamic_cast<const GetMapValue *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); m && m->child()->resolved() &&
                m->child()->data_type().id() == duckdb::LogicalTypeId::MAP &&
                duckdb::MapType::KeyType(m->child()->data_type()).id() == duckdb::LogicalTypeId::VARCHAR) {
                if (const auto *key = dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = m->key(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); key && !key->resolved()) unresolved_attribute(p, *key, "UNRESOLVED_MAP_KEY");
            }
            if (e->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE)) {
                std::vector<std::string> refs;
                e->foreach([&](const Expr &v) { if (const auto *r = dynamic_cast<const LateralColumnAliasReference *>([&] { const auto planning_checked_borrow = v; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) refs.push_back(r->name_parts().at(0)); });
                for (const auto &value : p->expressions()) if (const auto *a = dynamic_cast<const Alias *>([&] { const auto planning_checked_borrow = value; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                    a && std::find(refs.begin(), refs.end(), a->name()) != refs.end() && a->exists([](const Expr &v) { return dynamic_cast<const Generator *>([&] { const auto planning_checked_borrow = v; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) != nullptr; })) {
                    std::vector<std::string> names;
                    e->foreach([&](const Expr &v) { if (const auto *r = dynamic_cast<const LateralColumnAliasReference *>([&] { const auto planning_checked_borrow = v; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); r && std::find(names.begin(), names.end(), r->name()) == names.end()) names.push_back(r->name()); });
                    fail("UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GENERATOR", "0A000", {{"lca", quote_resolution_name(names)}, {"generatorExpr", sql_expr(*e)}}, CurrentOrigin::get());
                }
            }
        });
        ResolveReferencesInAggregate::check_unresolved_group_by_all(p);
        Expr staged_error;
        for (const auto &root : get_all_expressions(p)) root->foreach_up([&](const Expr &e) {
            if (const auto *a = dynamic_cast<const Attribute *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); a && !a->resolved()) unresolved_attribute(p, *a, "UNRESOLVED_COLUMN");
            else if (dynamic_cast<const Star *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) fail("INVALID_USAGE_OF_STAR_OR_REGEX", "42000", {{"elem", "'*'"}, {"prettyName", p->node_name()}}, e->origin());
            else if (const auto *w = dynamic_cast<const UnresolvedWindowExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) throw QueryCompilationErrors::window_specification_not_defined_error(w->window_spec().name);
            else if (const auto result = e->check_input_data_types(); result.is_failure()) fail_type_check(e, result);
            else if (dynamic_cast<const Cast *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !e->resolved()) throw CatalystInternalError("Found the unresolved Cast: " + e->simple_string(25), e->origin());
            else if (const auto *r = dynamic_cast<const RuntimeReplaceable *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); r && !r->replacement()->resolved()) throw CatalystInternalError("Cannot resolve runtime replaceable expression: " + sql_expr(*e), e->origin());
            else if (dynamic_cast<const Grouping *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const GroupingID *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) { if (!staged_error) staged_error = e; }
            else if (e->resolved() && !dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && std::any_of(e->children().begin(), e->children().end(), [](const Expr &c) { return dynamic_cast<const WindowFunction *>([&] { const auto planning_checked_borrow = c; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); })) {
                const auto it = std::find_if(e->children().begin(), e->children().end(), [](const Expr &c) { return dynamic_cast<const WindowFunction *>([&] { const auto planning_checked_borrow = c; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); });
                fail("WINDOW_FUNCTION_WITHOUT_OVER_CLAUSE", "42601", {{"funcName", sql_expr(**it)}}, e->origin());
            } else if (const auto *w = dynamic_cast<const WindowExpression *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                if (const auto *a = dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = w->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); a && a->is_distinct())
                    fail("DISTINCT_WINDOW_FUNCTION_UNSUPPORTED", "0A000", {{"windowExpr", sql_expr(*e)}}, e->origin());
                else if (dynamic_cast<const FrameLessOffsetWindowFunction *>([&] { const auto planning_checked_borrow = w->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                    const auto *frame = dynamic_cast<const SpecifiedWindowFrame *>([&] { const auto planning_checked_borrow = w->window_spec()->frame_specification(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                    if (frame && (w->window_spec()->order_spec().empty() || !frame->is_offset())) fail("WINDOW_FUNCTION_AND_FRAME_MISMATCH", "42K0E", {{"funcName", sql_expr(*w->window_function())}, {"windowExpr", sql_expr(*e)}}, e->origin());
                } else if (!dynamic_cast<const AggregateExpression *>([&] { const auto planning_checked_borrow = w->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) && !dynamic_cast<const AggregateWindowFunction *>([&] { const auto planning_checked_borrow = w->window_function(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                    fail("UNSUPPORTED_EXPR_FOR_WINDOW", "42P20", {{"sqlExpr", sql_expr(*w->window_function())}}, w->window_function()->origin());
            } else if (const auto sub = CurrentAccess::get().cast<const SubqueryExpression<LogicalPlan>>(e)) check_subquery_expression(p, sub);
            else if (const auto *random = dynamic_cast<const ExpressionWithRandomSeed *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); random && !random->seed_expression()->foldable())
                fail("SEED_EXPRESSION_IS_UNFOLDABLE", "42K08", {{"seedExpr", sql_expr(*random->seed_expression())}, {"exprWithSeed", sql_expr(*e)}}, e->origin());
            else if (const auto *parameter = dynamic_cast<const Parameter *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                fail("UNBOUND_SQL_PARAMETER", "42P02", {{"name", parameter->name()}}, e->origin());
            else if (const auto *a = dynamic_cast<const MultiAlias *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); a && a->child()->resolved() && !dynamic_cast<const Generator *>([&] { const auto planning_checked_borrow = a->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()))
                fail("MULTI_ALIAS_WITHOUT_GENERATOR", "42K0E", {{"expr", sql_expr(*a->child())}, {"names", joined(a->names(), [](const auto &s) { return s; })}}, e->origin());
        });
        if (staged_error) fail("UNSUPPORTED_GROUPING_EXPRESSION", "42K0E", {}, staged_error->origin());
        if (const auto travel = CurrentAccess::get().cast<const RelationTimeTravel>(p)) {
            if (const auto relation = CurrentAccess::get().cast<const UnresolvedRelation>(travel->relation()))
                fail("TABLE_OR_VIEW_NOT_FOUND", "42P01",
                    {{"relationName", quote_resolution_name(relation->multipart_identifier())}}, relation->origin());
        }
        // First operator match: the source cases are mutually exclusive.
        if (const auto *f = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); f && f->condition()->data_type() != duckdb::LogicalType::BOOLEAN)
            fail_non_boolean_filter(*f);
        else if (const auto *j = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && j->condition() && (*j->condition())->data_type() != duckdb::LogicalType::BOOLEAN)
            fail("JOIN_CONDITION_IS_NOT_BOOLEAN_TYPE", "42K0E", {{"joinCondition", sql_expr(**j->condition())}, {"conditionType", sql_type((*j->condition())->data_type())}}, p->origin());
        else if (const auto *j = dynamic_cast<const AsOfJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && j->condition() && (*j->condition())->data_type() != duckdb::LogicalType::BOOLEAN)
            throw CatalystInternalError("join condition '" + sql_expr(**j->condition()) + "' of type " + sql_type((*j->condition())->data_type()) + " is not a boolean.",p->origin());
        else if (const auto *j = dynamic_cast<const AsOfJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && j->tolerance_assertion()) {
            const auto assertion=*j->tolerance_assertion();
            if(!assertion->foldable())fail("AS_OF_JOIN.TOLERANCE_IS_UNFOLDABLE","42604",{},p->origin());
            const auto value=evaluate_constant(assertion);
            if(value.type()!=duckdb::LogicalType::BOOLEAN)throw CatalystInternalError("AsOfJoin tolerance assertion must return BOOLEAN",p->origin());
            if(value.IsNull() || !value.GetValue<bool>())fail("AS_OF_JOIN.TOLERANCE_IS_NON_NEGATIVE","42604",{},p->origin());
        }
        else if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (!a->grouping_expressions().empty() && !checks_value().grouping_type_check) throw UnsupportedAnalysisPath("CheckAnalysis native grouping capability unavailable");
            ExprUtils::assert_valid_aggregation(*a, checks_value().grouping_type_check);
        }
        else if (const auto *m = dynamic_cast<const CollectMetrics *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            if (m->name().empty()) fail("INVALID_OBSERVED_METRICS.MISSING_NAME", "42K0E", {{"operator", p->tree_string()}}, p->origin());
            for (const auto &metric : m->metrics()) check_metric(metric, metric);
        } else if (const auto *u = dynamic_cast<const Unpivot *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            const auto ids_snapshot = u->ids();
            const auto values_snapshot = u->values();
            const auto all_resolved = [](const auto &values) { return std::all_of(values.begin(), values.end(), [](const auto &e) { return e->resolved(); }); };
            const auto requires_attributes = [&](const auto &values, const std::string &given, const std::string &empty) {
                Expression::Children invalid;
                for (const auto &e : values) if (!dynamic_cast<const AttributeReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) invalid.push_back(e);
                if (!invalid.empty()) fail("UNPIVOT_REQUIRES_ATTRIBUTES", "42K0A", {{"given", given}, {"empty", empty}, {"expressions", expressions_sql(invalid)}}, CurrentOrigin::get());
            };
            if (u->children_resolved() && ids_snapshot && !values_snapshot && all_resolved(*ids_snapshot)) {
                requires_attributes(*ids_snapshot, "id", "value");
            } else if (u->children_resolved() && !ids_snapshot && values_snapshot) {
                Unpivot::NamedList values;
                for (const auto &group : *values_snapshot) values.insert(values.end(), group.begin(), group.end());
                if (all_resolved(values)) requires_attributes(values, "value", "id");
            }
            if (u->children_resolved() && ids_snapshot && values_snapshot && all_resolved(*ids_snapshot)) {
                if (values_snapshot->empty()) fail("UNPIVOT_REQUIRES_VALUE_COLUMNS", "42K0A", {}, CurrentOrigin::get());
                for (const auto &group : *values_snapshot) if (group.size() != u->value_column_names().size())
                    fail("UNPIVOT_VALUE_SIZE_MISMATCH", "428C4", {{"names", std::to_string(u->value_column_names().size())}}, CurrentOrigin::get());
            }
            if (u->can_be_coercioned() && !u->values_type_coercioned()) throw UnsupportedAnalysisPath("CheckAnalysis Unpivot type mismatch diagnostic formatting not yet ported");
        } else if (const auto *s = dynamic_cast<const Sort *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            for (const auto &order : s->order()) {
                if (!checks_value().ordering_type_check) throw UnsupportedAnalysisPath("CheckAnalysis native ordering capability unavailable");
                if (checks_value().ordering_type_check(order->data_type()).is_failure())
                    fail("EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822", {{"exprType", sql_type(order->data_type())}}, order->origin());
            }
        } else if (const auto *w = dynamic_cast<const Window *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            for (const auto &part : w->partition_spec()) {
                if (!checks_value().ordering_type_check) throw UnsupportedAnalysisPath("CheckAnalysis native ordering capability unavailable");
                if (checks_value().ordering_type_check(part->data_type()).is_failure()) fail("EXPRESSION_TYPE_IS_NOT_ORDERABLE", "42822", {{"expr", sql_expr(*part)}, {"exprType", sql_type(part->data_type())}}, part->origin());
            }
        } else if (const auto *l = dynamic_cast<const GlobalLimit *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check_limit_like_clause("limit", l->limit_expr());
        else if (const auto *l = dynamic_cast<const LocalLimit *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
            check_limit_like_clause("limit", l->limit_expr());
            if (const auto *o = dynamic_cast<const Offset *>([&] { const auto planning_checked_borrow = l->child(); return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }());
                o && (!checks_value().native_bigint_slice_counts ||
                    (l->limit_expr()->data_type() == duckdb::LogicalType::INTEGER &&
                     o->offset_expr()->data_type() == duckdb::LogicalType::INTEGER))) {
                const auto limit = evaluate_constant(l->limit_expr()).GetValue<int32_t>();
                const auto offset = evaluate_constant(o->offset_expr()).GetValue<int32_t>();
                if (std::numeric_limits<int32_t>::max() - limit < offset) fail("SUM_OF_LIMIT_AND_OFFSET_EXCEEDS_MAX_INT", "22003", {{"limit", std::to_string(limit)}, {"offset", std::to_string(offset)}}, o->origin());
            }
        } else if (const auto *o = dynamic_cast<const Offset *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check_limit_like_clause("offset", o->offset_expr());
        else if (const auto *l = dynamic_cast<const Tail *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check_limit_like_clause("tail", l->limit_expr());
        else if ((dynamic_cast<const Union *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const SetOperation *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) && p->children().size() > 1) {
            auto access = CurrentAccess::get();
            const auto intersect = access.cast<const Intersect>(p);
            const auto except = access.cast<const Except>(p);
            auto operation = SetOperationTypeCheck::Other;
            if (access.cast<const Union>(p)) operation = SetOperationTypeCheck::Union;
            else if (intersect) operation = intersect->is_all() ? SetOperationTypeCheck::IntersectAll : SetOperationTypeCheck::IntersectDistinct;
            else if (except) operation = except->is_all() ? SetOperationTypeCheck::ExceptAll : SetOperationTypeCheck::ExceptDistinct;
            const auto output = p->children().front()->output();
            for (size_t i = 1; i < p->children().size(); ++i) {
                const auto other = p->children()[i]->output();
                if (other.size() != output.size()) fail("NUM_COLUMNS_MISMATCH", "42826", {{"operator", p->node_name()}, {"firstNumColumns", std::to_string(output.size())}, {"invalidOrdinalNum", ordinal(i)}, {"invalidNumColumns", std::to_string(other.size())}}, p->origin());
                if (!checks_value().set_operation_types_compatible) throw UnsupportedAnalysisPath("CheckAnalysis native set-operation compatibility unavailable");
                for (size_t c = 0; c < output.size(); ++c) if (!checks_value().set_operation_types_compatible(other[c]->data_type(), output[c]->data_type(), operation))
                    fail("INCOMPATIBLE_COLUMN_TYPE", "42825", {{"operator", p->node_name()}, {"columnOrdinalNumber", ordinal(c)}, {"tableOrdinalNumber", ordinal(i)}, {"dataType1", sql_type(other[c]->data_type())}, {"dataType2", sql_type(output[c]->data_type())}, {"hint", ""}}, p->origin());
            }
        } else if (const auto *v = dynamic_cast<const CreateVariable *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); v && v->resolved() && v->default_expr()->child()->tree_pattern_bits().contains_pattern(TreePattern::PLAN_EXPRESSION)) {
            const auto ident = CurrentAccess::get().cast<const ResolvedIdentifier>(v->name());
            if (!ident) throw CatalystInternalError("CreateVariable resolved name is not ResolvedIdentifier", p->origin());
            auto parts = ident->identifier()->name_space(); parts.push_back(ident->identifier()->name()); parts.insert(parts.begin(), ident->catalog()->name());
            fail("INVALID_DEFAULT_VALUE.SUBQUERY_EXPRESSION", "42623", {{"statement", "DECLARE VARIABLE"}, {"colName", quote_resolution_name(parts)}, {"defaultValue", v->default_expr()->original_sql()}}, CurrentOrigin::get());
        }
        // Second operator match: preserve the source branch shielding order.
        const auto missing = p->missing_input();
        if (!p->children().empty() && !missing.empty()) {
            const auto input = p->input_set();
            if (!checks_value().name_comparator) throw UnsupportedAnalysisPath("CheckAnalysis name resolver unavailable");
            Expression::Children same_name;
            const auto input_attributes = input.iterator();
            for (const auto &a : missing.iterator()) if (std::any_of(input_attributes.begin(), input_attributes.end(), [&](const auto &b) { return checks_value().name_comparator(a->name(), b->name()); })) same_name.push_back(a);
            std::map<std::string, std::string> params{{"missingAttributes", joined(missing.iterator(), [](const auto &a) { return sql_expr(*a); })}, {"input", joined(input.iterator(), [](const auto &a) { return sql_expr(*a); })}, {"operator", p->simple_string(25)}};
            if (!same_name.empty()) params.emplace("operation", expressions_sql(same_name));
            lemo::diagnose_compilation("lp.analysis",__FILE__,__LINE__,[&] {
                const auto ids=[](const auto &attributes) {
                    std::string result;
                    size_t count=0;
                    for (const auto &attribute : attributes) {
                        if (count==8) { result+=",..."; break; }
                        if (count++) result+=",";
                        result+=std::to_string(attribute->expr_id().id);
                    }
                    return result;
                };
                return lemo::compilation_node_summary(p)+" input_expr_ids=["+ids(input_attributes)+
                    "] missing_expr_ids=["+ids(missing.iterator())+"]";
            },[&] {
                fail("MISSING_ATTRIBUTES." + std::string(same_name.empty() ? "RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT" : "RESOLVED_ATTRIBUTE_APPEAR_IN_OPERATION"), "XX000", std::move(params), p->origin());
            });
        } else if (const auto *proj = dynamic_cast<const Project *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) check_unspecified_window(Expression::Children(proj->project_list().begin(), proj->project_list().end()));
        else if (const auto *a = dynamic_cast<const Aggregate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); a && PlanHelper::special_expressions_in_unsupported_operator(*p).empty()) { const auto aggregates = a->aggregate_expressions(); check_unspecified_window(Expression::Children(aggregates.begin(), aggregates.end())); }
        else if (const auto *j = dynamic_cast<const Join *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && !j->duplicate_resolved()) throw CatalystInternalError("Failure when resolving conflicting references in Join: " + plan->tree_string(), p->origin());
        else if (const auto *j = dynamic_cast<const AsOfJoin *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); j && !j->duplicate_resolved())
            throw CatalystInternalError("Failure when resolving conflicting references in AsOfJoin: " + plan->tree_string() + "\nConflicting attributes: " +
                joined(j->left()->output_set().intersect(j->right()->output_set()).iterator(),[](const auto &a){return sql_expr(*a);}),p->origin());
        else if (const auto *s = dynamic_cast<const SetOperation *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()); s && !s->duplicate_resolved()) throw CatalystInternalError("Failure when resolving conflicting references in " + p->node_name() + ": " + plan->tree_string(), p->origin());
        else {
            // Spark's Map/Variant bans reflect its local engine limitations.
            // DuckDB owns admissible key types; do not copy Spark type tables.
            LogicalPlan::Attributes keys;
            if (dynamic_cast<const Distinct *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }()) || dynamic_cast<const SetOperation *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) keys = p->output();
            else if (const auto *d = dynamic_cast<const Deduplicate *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) keys = d->keys();
            if (!keys.empty()) {
                if (!checks_value().grouping_type_check) throw UnsupportedAnalysisPath("CheckAnalysis native set key capability unavailable");
                for (const auto &key : keys) if (checks_value().grouping_type_check(key->data_type()).is_failure()) throw UnsupportedAnalysisPath("DuckDB set-operation key type unsupported: " + key->data_type().ToString());
            }
            if (const auto *r = dynamic_cast<const RepartitionByExpression *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) {
                for (const auto &key : r->partition_expressions()) {
                    if (!checks_value().grouping_type_check) throw UnsupportedAnalysisPath("CheckAnalysis native partition key capability unavailable");
                    if (checks_value().grouping_type_check(key->data_type()).is_failure()) throw UnsupportedAnalysisPath("DuckDB partition key type unsupported: " + key->data_type().ToString());
                }
            }
            const auto expressions = p->expressions();
            if (std::any_of(expressions.begin(), expressions.end(), [](const Expr &e) { return !e->deterministic(); }) && !allows_nondeterminism(p))
                fail("INVALID_NON_DETERMINISTIC_EXPRESSIONS", "42K0E", {{"sqlExprs", expressions_sql(expressions)}}, p->origin());
            const auto special = PlanHelper::special_expressions_in_unsupported_operator(*p);
            if (!special.empty()) {
                if (const auto *f = dynamic_cast<const Filter *>([&] { const auto planning_checked_borrow = p; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) fail("INVALID_WHERE_CONDITION", "42903", {{"condition", sql_expr(*f->condition())}, {"expressionList", expressions_sql(special, false)}}, p->origin());
                fail("UNSUPPORTED_EXPR_FOR_OPERATOR", "42K0E", {{"invalidExprSqls", expressions_sql(special)}}, p->origin());
            }
        }
    });
    check_collected_metrics(plan);
    for (const auto &check : extended_check_rules()) check(plan);
    plan->foreach_up([&](const Plan &p) {
        if (!p->resolved()) throw CatalystInternalError("Found the unresolved operator: " + p->simple_string(25), p->origin());
        for (const auto &root : p->expressions()) root->foreach([&](const Expr &e) {
            if (dynamic_cast<const LateralColumnAliasReference *>([&] { const auto planning_checked_borrow = e; return planning_checked_borrow ? &*planning_checked_borrow : nullptr; }())) set_preempted_error(CatalystInternalError("Resolved plan should not contain any LateralColumnAliasReference. Plan: " + p->tree_string(), e->origin()));
        });
    });
}
} // namespace lemo::catalyst
