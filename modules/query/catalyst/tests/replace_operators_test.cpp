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
#include "lemo/catalyst/optimizer/replace_operators.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/replicate_rows.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
class ConfigurationRuntime final : public lemo::sql::internal::SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { return false; }
    bool is_testing() const override { return true; }
};
namespace d = duckdb;
using Plan = LogicalPlan::Ptr;
using Expr = Expression::Ptr;
using Backend = PlanningBorrow<const SetOperationBackend>;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error=std::invalid_argument, class F> void rejects(F action, const char *message) {
    bool rejected = false;
    try { action(); } catch (const Error &) { rejected = true; }
    check(rejected, message);
}
template<class T, class U> PlanningBorrow<const T> as(const PlanningBorrow<U> &value) {
    auto result = cast<const T>(value);
    check(bool(result), "unexpected replacement node type"); return result;
}
auto attr(const std::string &name, d::LogicalType type = d::LogicalType::INTEGER) {
    return make<AttributeReference>(name, std::move(type), true);
}
auto relation(LogicalPlan::Attributes output) { return make<LocalRelation>(std::move(output)); }
bool same(Expr left, Expr right) { return left->fast_equals(*right); }
void output_is(const Plan &plan, const LogicalPlan::Attributes &expected) {
    const auto actual = plan->output(); check(actual.size() == expected.size(), "output width retained");
    for (size_t i = 0; i < actual.size(); ++i)
        check(same(actual[i], expected[i]), "output order, type and ExprId retained");
}
auto aggregate_call(const PlanningBorrow<const NamedExpression> &expression) {
    return as<AggregateExpression>(as<Alias>(expression)->child());
}
void native_call(const PlanningBorrow<const NamedExpression> &expression,
    const PlanningBorrow<const NativeAggregateFunction> &expected, Expr argument) {
    auto call = aggregate_call(expression);
    auto function = as<NativeAggregateFunction>(call->aggregate_function());
    check(function->resolved() && function->definition()->equals(*expected->definition()), "actual native aggregate binding retained");
    check(function->children().size() == 1 && same(function->children()[0], argument), "native aggregate argument identity");
    check(call->mode() == AggregateMode::Complete && !call->is_distinct() && !call->filter(), "source aggregate wrapper defaults");
}
void distinct_rules(const Backend &backend) {
    auto a = attr("a"), b = attr("b"), c = attr("c"), e = attr("d");
    auto l = relation({a, b}), r = relation({c, e});
    auto intersect=make<ReplaceIntersectWithSemiJoin>(backend);auto except=make<ReplaceExceptWithAntiJoin>(backend);
    for (bool is_intersect : {false, true}) {
        Plan original = is_intersect ? Plan(make<Intersect>(l, r, false)) : Plan(make<Except>(l, r, false));
        auto result = as<Distinct>(is_intersect ? intersect->apply(original) : except->apply(original));
        auto join = as<Join>(result->child());
        check(join->left() == l && join->right() == r, "DISTINCT retains source inputs");
        check(is_intersect ? bool(cast<const LeftSemi>(join->join_type())) :
            bool(cast<const LeftAnti>(join->join_type())), "source semi/anti join kind");
        check(bool(join->condition()), "two-column join condition present");
        auto both = as<And>(*join->condition());
        auto first = as<EqualNullSafe>(both->left()), second = as<EqualNullSafe>(both->right());
        check(same(first->left(), a) && same(first->right(), c) && same(second->left(), b) && same(second->right(), e), "each zipped column uses native null-safe equality");
        check(first->resolved() && second->resolved(), "native comparison definitions bound");
        output_is(result, l->output());
    }
    auto all_i = make<Intersect>(l, r, true); auto all_e = make<Except>(l, r, true);
    check(intersect->apply(all_i) == all_i && except->apply(all_e) == all_e, "ALL cannot enter DISTINCT join rules");
    auto empty_l = relation({}), empty_r = relation({});
    auto empty = as<Join>(as<Distinct>(intersect->apply(make<Intersect>(empty_l, empty_r, false)))->child());
    check(!empty->condition(), "zero-width source uses absent join condition");
    rejects<std::logic_error>([&] { intersect->apply(make<Intersect>(l, relation({c}), false)); }, "width mismatch rejected");
    rejects([&] { except->apply(make<Except>(l, relation({c, attr("s", d::LogicalType::VARCHAR)}), false)); }, "unaligned native types rejected");
    rejects([&] { intersect->apply(make<Intersect>(l, l, false)); }, "analysis must deduplicate input ExprIds first");
    auto held = make<ScalarSubquery>(make<Intersect>(l, r, false));
    auto host = make<Project>(Project::ProjectList{make<Alias>(held, "held")}, make<OneRowRelation>());
    check(intersect->apply(host) == host, "ordinary replacement does not descend into held plans");
}
class ReplaceBatch final : public Optimizer {
    struct GCArgs { BaseGCArgs base; };
    friend struct lemo::catalyst::NodeFactory<ReplaceBatch>;
    static GCArgs prepare(PlanningOwnerAccess &access, Backend backend) {
        OptimizerServices::Arguments native;
        native.set_operations = backend;
        OptimizerSettings settings;
        settings.services = NodeFactory<OptimizerServices>::make(access, native);
        return {prepare_base(access, {}, settings)};
    }
public:
    ReplaceBatch(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Optimizer(access, std::move(args.base)) {}
    std::vector<Batch> default_batches() const override { return {replace_operators_batch()}; }
};
// Fixed ReplaceOperatorSuite: same-source Filter/Project shapes, identity
// mapping, NULL protection and the AntiJoin alternative.
void except_filter_rule(const Backend &backend, d::Connection &connection) {
    auto rule = make<ReplaceExceptWithFilter>();
    auto left = relation({attr("a"), attr("b")});
    auto right = as<LocalRelation>(left->new_instance());
    auto pred = [&](const LogicalPlan::Ptr &input, int index, int value) -> Expr {
        lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(input->output()));
        return compiler.bind_comparison(make<GreaterThan>(input->output().at(index), make<Literal>(d::Value::INTEGER(value))));
    };
    auto project_all = [&](const Plan &input) -> Plan {
        const auto output = input->output();
        return make<Project>(Project::ProjectList(output.begin(), output.end()), input);
    };
    const Plan lf = make<Filter>(pred(left, 1, 1), left);
    const Plan rf = make<Filter>(pred(right, 1, 0), make<Filter>(pred(right, 0, 1), right));
    const std::vector<std::pair<Plan, Plan>> shapes{
        {lf, rf}, {left, rf}, {project_all(left), project_all(rf)},
        {lf, project_all(rf)}, {project_all(lf), rf}};
    for (const auto &shape : shapes) {
        auto input = make<Except>(shape.first, shape.second, false);
        auto result = as<Distinct>(rule->apply(input));
        auto filter = as<Filter>(result->child());
        auto coalesce = as<Coalesce>(as<Not>(filter->condition())->child());
        check(filter->child() == shape.first && coalesce->children().size() == 2 &&
            as<Literal>(coalesce->children()[1])->value() == d::Value::BOOLEAN(false), "source left input and NULL-to-false protection");
        check(!as<And>(coalesce->children()[0])->references().intersect(right->output_set()).size(),
            "right ExprIds replaced by actual left output");
        check(coalesce->children()[0]->references().subset_of(shape.first->output_set()), "rewritten references in left scope");
        (void)lemo::CatalystExpressionCompiler(connection, AttributeSeq(shape.first->output())).compile(filter->condition());
        output_is(result, shape.first->output());
        check(rule->apply(result) == result, "replacement is stable");
    }
    auto input = make<Except>(left, rf, false);
    auto batch = make<ReplaceBatch>(backend);
    auto grouped = as<Aggregate>(batch->execute(input));
    check(bool(cast<const Filter>(grouped->child())), "real seven-rule fixed point lowers eligible EXCEPT through Filter then Aggregate");
    check(!grouped->exists([](const Plan &node) { return bool(cast<const Except>(node)) || bool(cast<const Distinct>(node)); }),
        "batch leaves no mandatory EXCEPT/Distinct lowering");
    auto configuration = lemo::sql::internal::SQLConf::get();
    check(configuration->replace_except_with_filter(), "source default enables EXCEPT filter replacement");
    configuration->set_conf_string("spark.sql.optimizer.replaceExceptWithFilter", "false");
    check(rule->apply(input) == input, "query configuration disables optional replacement");
    auto grouped_fallback = as<Aggregate>(batch->execute(input));
    check(bool(cast<const LeftAnti>(as<Join>(grouped_fallback->child())->join_type())),
        "real complete batch lowers disabled replacement to Aggregate/AntiJoin");
    auto fallback = as<Join>(as<Distinct>(make<ReplaceExceptWithAntiJoin>(backend)->apply(input))->child());
    check(bool(cast<const LeftAnti>(fallback->join_type())), "disabled optimization retains real AntiJoin lowering");
    configuration->unset_conf("spark.sql.optimizer.replaceExceptWithFilter");
    auto all = make<Except>(left, rf, true);
    check(rule->apply(all) == all, "ALL excluded");
    // Two empty LocalRelations are semantically equal regardless of names.
    // A singleton projected source is genuinely different from the empty left.
    auto other_source = make<Project>(Project::ProjectList{
        make<Alias>(make<Literal>(d::Value::INTEGER(1)), "x"),
        make<Alias>(make<Literal>(d::Value::INTEGER(2)), "y")}, make<OneRowRelation>());
    auto different = make<Except>(left, make<Filter>(Literal::true_literal(), other_source), false);
    check(rule->apply(different) == different, "different projected source excluded");
    auto duplicate_left = project_all(left);
    duplicate_left = make<Project>(Project::ProjectList{left->output().at(0), left->output().at(0)}, left);
    auto duplicate_right = make<Project>(Project::ProjectList{right->output().at(0), right->output().at(0)}, rf);
    auto duplicates = make<Except>(duplicate_left, duplicate_right, false);
    check(rule->apply(duplicates) == duplicates, "duplicate left output names excluded");
    auto narrow_left = make<Project>(Project::ProjectList{left->output().at(0)}, left);
    auto narrow_right = make<Project>(Project::ProjectList{right->output().at(0)}, make<Filter>(pred(right, 1, 0), right));
    auto hidden = make<Except>(narrow_left, narrow_right, false);
    check(rule->apply(hidden) == hidden, "right predicate absent from left output excluded");
    auto subquery_filter = make<Filter>(make<IsNotNull>(make<ScalarSubquery>(make<Project>(Project::ProjectList{right->output().at(0)}, right))), right);
    auto subquery = make<Except>(left, subquery_filter, false);
    check(rule->apply(subquery) == subquery, "held subquery expressions excluded");
    auto random_filter = make<Filter>(make<IsNotNull>(make<Rand>(make<Literal>(d::Value::BIGINT(1)))), right);
    auto random = make<Except>(left, random_filter, false);
    check(rule->apply(random) == random, "nondeterministic predicate excluded");
    rejects([&] { rule->apply(nullptr); }, "null replacement plan rejected");
}
void deduplicate_rule(const Backend &backend, d::Connection &connection) {
    auto rule=make<ReplaceDeduplicateWithAggregate>(backend);
    auto a = attr("a"), b = attr("b"); auto input = relation({a, b});
    auto result = as<Aggregate>(rule->apply(make<Deduplicate>(LogicalPlan::Attributes{a}, input)));
    check(result->child() == input && result->grouping_expressions().size() == 1 && same(result->grouping_expressions().at(0), a), "dedup grouping key and input retained");
    check(same(result->aggregate_expressions().at(0), a), "dedup key remains direct output");
    native_call(result->aggregate_expressions().at(1), lemo::bind_native_first(connection, b, false), b);
    check(result->output().at(1)->name() == b->name(), "First preserves output name");
    auto empty = as<Aggregate>(rule->apply(make<Deduplicate>(LogicalPlan::Attributes{}, relation({}))));
    check(empty->grouping_expressions().size() == 1 && as<Literal>(empty->grouping_expressions().at(0))->value() == d::Value::INTEGER(1), "empty grouping becomes literal one, not global aggregate");
    auto duplicates = make<Project>(Project::ProjectList{a, a, b}, input);
    auto parent = make<Project>(Project::ProjectList{a, b}, make<Deduplicate>(LogicalPlan::Attributes{b}, duplicates));
    auto rewritten = as<Project>(rule->apply(parent)); auto grouped = as<Aggregate>(rewritten->child());
    check(grouped->aggregate_expressions().at(0) == grouped->aggregate_expressions().at(1), "duplicate attribute reuses one Alias object");
    check(rewritten->output().at(0)->expr_id() == grouped->output().at(0)->expr_id() && rewritten->output().at(1)->expr_id() == b->expr_id(), "new-output mapping rebinds parent references");
    auto stream = make<Deduplicate>(LogicalPlan::Attributes{a}, make<LocalRelation>(LogicalPlan::Attributes{a, b}, nullptr, true));
    check(rule->apply(stream) == stream, "streaming deduplicate stays unchanged");
    auto held = make<ScalarSubquery>(make<Deduplicate>(LogicalPlan::Attributes{a}, input));
    auto host = make<Project>(Project::ProjectList{make<Alias>(held, "held")}, make<OneRowRelation>());
    check(rule->apply(host) == host, "dedup does not enter held subquery");
}
auto marker(const PlanningBorrow<const Project> &project, size_t index) {
    return as<Literal>(as<Alias>(project->project_list()[index])->child());
}
void all_rules(const Backend &backend, d::Connection &connection) {
    auto a = attr("a"), b = attr("b"), c = attr("c"), e = attr("d");
    auto left_input = relation({a, b}), right_input = relation({c, e});
    Expr source_condition = backend->comparison(make<GreaterThan>(a, make<Literal>(d::Value::INTEGER(0))));
    Plan l = make<Filter>(source_condition, left_input), r = right_input;
    for (bool intersect : {false, true}) {
        Plan source = intersect ? Plan(make<Intersect>(l, r, true)) : Plan(make<Except>(l, r, true));
        auto result = as<Project>(intersect ? make<RewriteIntersectAll>(backend)->apply(source) : make<RewriteExceptAll>(backend)->apply(source));
        auto held = make<ScalarSubquery>(source);
        auto host = make<Project>(Project::ProjectList{make<Alias>(held, "held")}, make<OneRowRelation>());
        check((intersect ? make<RewriteIntersectAll>(backend)->apply(host) : make<RewriteExceptAll>(backend)->apply(host)) == host, "ALL replacement does not enter held subquery");
        output_is(result, l->output());
        auto generate = as<Generate>(result->child()); auto rows = as<ReplicateRows>(generate->generator());
        check(generate->unrequired_child_index().empty() && !generate->outer() && !generate->qualifier(), "source Generate flags");
        check(generate->generator_output().size() == 2 && same(generate->generator_output().at(0), a) && same(generate->generator_output().at(1), b), "Generate uses source output identities");
        check(rows->children().size() == 3 && same(rows->children()[1], a) && same(rows->children()[2], b), "replicator multiplier followed by ordered original columns");
        PlanningBorrow<const Filter> filter;
        if (intersect) {
            auto minimum_project = as<Project>(generate->child());
            check(minimum_project->project_list().size() == 3 && same(minimum_project->project_list()[0], a) && same(minimum_project->project_list()[1], b), "Spark min-count Project keeps source columns before multiplier");
            auto minimum_alias = as<Alias>(minimum_project->project_list()[2]); auto minimum = as<If>(minimum_alias->child());
            check(same(rows->children()[0], minimum_alias->to_attribute()), "replicate multiplier references min Alias");
            auto compare = as<GreaterThan>(minimum->predicate());
            check(same(minimum->true_value(), compare->right()) && same(minimum->false_value(), compare->left()), "minimum count selects smaller native count");
            filter = as<Filter>(minimum_project->child());
            auto both = as<And>(filter->condition());
            for (auto condition : {both->left(), both->right()}) {
                auto ge = as<GreaterThanOrEqual>(condition);
                check(as<Literal>(ge->right())->value() == d::Value::BIGINT(1), "both counts must be at least one");
            }
        } else {
            const auto seed = as<Project>(generate->child());
            const auto count = as<Alias>(seed->project_list().front());
            const auto checked_count = as<Cast>(count->child());
            filter = as<Filter>(seed->child()); auto gt = as<GreaterThan>(filter->condition());
            check(gt->left()->data_type() == d::LogicalType::HUGEINT &&
                same(checked_count->child(), gt->left()) &&
                same(rows->children()[0], count->to_attribute()) &&
                checked_count->data_type() == d::LogicalType::BIGINT,
                "EXCEPT filters native wide counts before projecting its checked BIGINT multiplier");
            check(gt->right()->data_type() == d::LogicalType::HUGEINT && bool(cast<const Cast>(gt->right())), "SUM threshold uses bound native cast to HUGEINT");
        }
        auto aggregate = as<Aggregate>(filter->child()); auto united = as<Union>(aggregate->child());
        check(aggregate->grouping_expressions().size() == 2 && same(aggregate->grouping_expressions().at(0), a) && same(aggregate->grouping_expressions().at(1), b), "ALL groups by original ordered columns");
        auto lp = as<Project>(united->children()[0]), rp = as<Project>(united->children()[1]);
        check(lp->child() == l && rp->child() == r && as<Filter>(lp->child())->condition() == source_condition, "both original children and source condition retained");
        if (intersect) {
            check(marker(lp, 0)->value() == d::Value::BOOLEAN(true) && marker(lp, 1)->value().IsNull() && marker(rp, 0)->value().IsNull() && marker(rp, 1)->value() == d::Value::BOOLEAN(true), "true/null boolean markers discriminate sources");
            check(marker(lp, 1)->data_type() == d::LogicalType::BOOLEAN && marker(rp, 0)->data_type() == d::LogicalType::BOOLEAN, "NULL markers retain native BOOLEAN type");
            native_call(aggregate->aggregate_expressions().at(0), lemo::bind_native_count(connection, united->output().at(0)), united->output().at(0));
            native_call(aggregate->aggregate_expressions().at(1), lemo::bind_native_count(connection, united->output().at(1)), united->output().at(1));
            check(same(aggregate->aggregate_expressions().at(2), a) && same(aggregate->aggregate_expressions().at(3), b), "count aggregate outputs precede original columns");
        } else {
            check(marker(lp, 0)->value() == d::Value::BIGINT(1) && marker(rp, 0)->value() == d::Value::BIGINT(-1), "signed BIGINT EXCEPT markers");
            const auto calls = aggregate->aggregate_expressions();
            check(!calls.empty(), "EXCEPT aggregate has a SUM output");
            native_call(calls.back(), lemo::bind_native_sum(connection, united->output().at(0)), united->output().at(0));
            check(same(aggregate->aggregate_expressions().at(0), a) && same(aggregate->aggregate_expressions().at(1), b), "EXCEPT aggregate preserves original output order before SUM");
        }
        rejects([&] { lemo::CatalystExpressionCompiler(connection, AttributeSeq(generate->child()->output())).compile(rows); }, "ordinary expression compiler must reject unimplemented row generator execution");
    }
    auto distinct_e = make<Except>(l, r, false);
    auto distinct_i = make<Intersect>(l, r, false);
    check(make<RewriteExceptAll>(backend)->apply(distinct_e) == distinct_e && make<RewriteIntersectAll>(backend)->apply(distinct_i) == distinct_i, "ALL rules leave DISTINCT variants alone");
    for (auto type : {d::LogicalType::LIST(d::LogicalType::INTEGER), d::LogicalType(d::LogicalType::INTERVAL)}) {
        auto x = relation({attr("x", type)}), y = relation({attr("y", type)});
        rejects([&] { make<RewriteExceptAll>(backend)->apply(make<Except>(x, y, true)); }, "unqualified ALL key domain explicitly rejected");
        rejects([&] { make<RewriteIntersectAll>(backend)->apply(make<Intersect>(x, y, true)); }, "unqualified INTERSECT ALL domain explicitly rejected");
    }
    auto uuid_left = relation({attr("uuid_left", d::LogicalType::UUID)});
    auto uuid_right = relation({attr("uuid_right", d::LogicalType::UUID)});
    check(make<RewriteExceptAll>(backend)->apply(make<Except>(uuid_left, uuid_right, true))->resolved() &&
          make<RewriteIntersectAll>(backend)->apply(make<Intersect>(uuid_left, uuid_right, true))->resolved(),
          "qualified UUID keys use the native scalar grouping domain");
    rejects<std::logic_error>([&] { make<RewriteExceptAll>(backend)->apply(make<Except>(l, relation({c}), true)); }, "ALL width mismatch rejected");
    rejects([&] { make<RewriteIntersectAll>(backend)->apply(make<Intersect>(l, l, true)); }, "ALL requires deduplicated input identities");
    rejects([&] { make<RewriteExceptAll>(backend)->apply(make<Except>(l, relation({c, attr("big", d::LogicalType::BIGINT)}), true)); }, "ALL requires analyzed type alignment");
    auto aliased = d::LogicalType(d::LogicalType::INTEGER).WithAlias("custom_integer");
    rejects([&] { backend->validate_all_keys({attr("alias", aliased)}); }, "aliased integral ALL domain rejected");
    const auto counts = connection.Query("SELECT 9223372036854775807::HUGEINT, 9223372036854775808::HUGEINT");
    check(!counts->HasError(), "wide count fixture must bind");
    const auto values = counts->Fetch();
    check(values && values->size() == 1 && values->ColumnCount() == 2, "wide count fixture has one row and two columns");
    const auto compile_count = [&](const d::Value &value) {
        const auto count = backend->checked_replication_count(make<Literal>(value));
        return lemo::CatalystExpressionCompiler(connection, AttributeSeq({})).compile(count);
    };
    const auto maximum_count = compile_count(values->GetValue(0, 0));
    const auto overflowing_count = compile_count(values->GetValue(1, 0));
    connection.context->RunFunctionInTransaction([&] {
        check(d::ExpressionExecutor::EvaluateScalar(*connection.context, *maximum_count) == d::Value::BIGINT(INT64_MAX),
            "maximum positive BIGINT multiplier remains exact");
        bool overflow = false;
        try {
            (void)d::ExpressionExecutor::EvaluateScalar(*connection.context, *overflowing_count);
        } catch (const d::Exception &error) {
            const auto type = d::ErrorData(error).Type();
            overflow = type == d::ExceptionType::CONVERSION || type == d::ExceptionType::OUT_OF_RANGE;
        }
        check(overflow, "positive replication count larger than BIGINT must raise a range error");
    });
}
void generator_contract(d::Connection &connection) {
    auto huge = attr("n", d::LogicalType::HUGEINT);
    auto nested_type = d::LogicalType::LIST(d::LogicalType::INTEGER);
    auto annotations = TypeAnnotations::collection(nested_type, false);
    auto value = make<AttributeReference>("value", nested_type, false, Metadata{}, ExprId::new_expr_id(), std::vector<std::string>{}, annotations);
    auto z = attr("z");
    auto rows = make<ReplicateRows>(Expression::Children{huge, value, z});
    auto fields = rows->element_schema_annotations()->fields();
    check(rows->resolved() && fields.size() == 2 && fields[0].name == "col0" && fields[1].name == "col1", "integral HUGEINT multiplier and positional generator schema");
    check(fields[0].nullable && fields[1].nullable && same_type_annotations(fields[0].type_annotations, annotations), "source nullable defaults and nested annotations retained");
    auto count_only = make<ReplicateRows>(Expression::Children{huge});
    check(count_only->element_schema_annotations()->fields().empty() && count_only->resolved(), "count-only generator has zero output columns");
    check(!make<ReplicateRows>(Expression::Children{attr("n", d::LogicalType::VARCHAR)})->resolved(), "nonintegral multiplier is unresolved");
    rejects([&] { make<ReplicateRows>(Expression::Children{}); }, "empty generator children rejected");
    rejects([&] { make<ReplicateRows>(Expression::Children{huge, nullptr}); }, "null generator child rejected");
    rejects([&] { lemo::CatalystExpressionCompiler(connection, AttributeSeq({huge, value, z})).compile(rows); }, "Generator descriptor cannot execute as scalar expression");
}
// Native SQL formula oracle only: this does not execute the rewritten LP or a
// ReplicateRows Task. DuckDB performs all counting, NULL grouping and replication.
void native_formula_oracle(d::Connection &connection) {
    const std::vector<std::pair<std::string, std::string>> inputs = {
        {"VALUES (1),(1),(1),(2),(NULL::INTEGER),(NULL::INTEGER)", "VALUES (1),(1),(3),(NULL::INTEGER)"},
        {"SELECT NULL::INTEGER WHERE false", "VALUES (1),(NULL::INTEGER)"},
        {"VALUES (1),(NULL::INTEGER)", "SELECT NULL::INTEGER WHERE false"},
        {"VALUES (1),(1),(NULL::INTEGER)", "VALUES (1),(1),(1),(NULL::INTEGER),(NULL::INTEGER)"}
    };
    for (const auto &input : inputs) for (bool intersect : {false, true}) {
        std::string formula = intersect ?
            "SELECT x, least(count(v1),count(v2)) AS n FROM (SELECT x,true v1,NULL::BOOLEAN v2 FROM l UNION ALL SELECT x,NULL::BOOLEAN,true FROM r) u GROUP BY x HAVING count(v1)>=1 AND count(v2)>=1" :
            "SELECT x,sum(v) AS n FROM (SELECT x,1::BIGINT v FROM l UNION ALL SELECT x,-1::BIGINT FROM r) u GROUP BY x HAVING sum(v)>0";
        std::string sql = "WITH l(x) AS (" + input.first + "), r(x) AS (" + input.second + "), expected AS (SELECT x FROM l " +
            (intersect ? "INTERSECT ALL" : "EXCEPT ALL") + " SELECT x FROM r), counts AS (" + formula +
            "), actual AS (SELECT x FROM counts, LATERAL unnest(range(0::BIGINT,cast(n AS BIGINT))) replicas(i)), delta AS ((SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)) SELECT count(*) FROM delta";
        auto result = connection.Query(sql);
        if (result->HasError()) throw std::runtime_error(result->GetError());
        auto chunk = result->Fetch();
        check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0) == d::Value::BIGINT(0), "native ALL formula matches native set operation for duplicates, NULLs and empty output");
    }
}
void invalid_inputs(const Backend &backend) {
    rejects([] { make<ReplaceDeduplicateWithAggregate>(Backend{}); }, "missing dedup backend rejected");
    rejects([] { make<ReplaceIntersectWithSemiJoin>(Backend{}); }, "missing semi backend rejected");
    rejects([] { make<ReplaceExceptWithAntiJoin>(Backend{}); }, "missing anti backend rejected");
    rejects([] { make<RewriteExceptAll>(Backend{}); }, "missing ALL EXCEPT backend rejected");
    rejects([] { make<RewriteIntersectAll>(Backend{}); }, "missing ALL INTERSECT backend rejected");
    rejects([] { make<lemo::NativeSetOperationBackend>(lemo::NativePlanningConnection{}); }, "missing native connection rejected");
    rejects([&] { make<ReplaceDeduplicateWithAggregate>(backend)->apply(nullptr); }, "null dedup plan rejected");
    rejects([&] { make<ReplaceIntersectWithSemiJoin>(backend)->apply(nullptr); }, "null semi plan rejected");
    rejects([&] { make<ReplaceExceptWithAntiJoin>(backend)->apply(nullptr); }, "null anti plan rejected");
    rejects([&] { make<RewriteExceptAll>(backend)->apply(nullptr); }, "null EXCEPT ALL plan rejected");
    rejects([&] { make<RewriteIntersectAll>(backend)->apply(nullptr); }, "null INTERSECT ALL plan rejected");
}
} // namespace

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    using SQLConf = lemo::sql::internal::SQLConf;
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        SQLConf::ExistingScope configuration(std::make_shared<SQLConf>());
        d::DuckDB database(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));auto connection=lease.get();
        auto backend=make<lemo::NativeSetOperationBackend>(lease);
        scenario(backend, connection);
    });
}
} // namespace

TEST(ReplaceOperators, DistinctRules) {
    with_fixture([](auto &backend, const auto &) { distinct_rules(backend); });
}

TEST(ReplaceOperators, ExceptFilterRule) {
    with_fixture([](auto &backend, const auto &connection) { except_filter_rule(backend, *connection); });
}

TEST(ReplaceOperators, DeduplicateRule) {
    with_fixture([](auto &backend, const auto &connection) { deduplicate_rule(backend, *connection); });
}

TEST(ReplaceOperators, AllRules) {
    with_fixture([](auto &backend, const auto &connection) { all_rules(backend, *connection); });
}

TEST(ReplaceOperators, GeneratorContract) {
    with_fixture([](auto &, const auto &connection) { generator_contract(*connection); });
}

TEST(ReplaceOperators, NativeFormulaOracle) {
    with_fixture([](auto &, const auto &connection) { native_formula_oracle(*connection); });
}

TEST(ReplaceOperators, InvalidInputs) {
    with_fixture([](auto &backend, const auto &) { invalid_inputs(backend); });
}

int main(int argc, char **argv) {
    lemo::sql::internal::SQLConf::set_runtime(std::make_shared<ConfigurationRuntime>());
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
