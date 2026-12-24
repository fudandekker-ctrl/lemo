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
#include "lemo/native_planning/catalyst_analyzer_read.hpp"
#include "lemo/native_planning/catalyst_analyzer_settings.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/analysis/plan_with_unresolved_identifier.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/analyzer_resolution_services.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/function_resolution.hpp"
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <algorithm>
#include <iostream>
#include <tuple>
namespace {
using namespace lemo;
namespace c = lemo::catalyst;
namespace d = duckdb;
using LP = c::LogicalPlan::Ptr;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Left, class Right> bool same_output(const c::PlanningBorrow<Left> &left, const c::PlanningBorrow<Right> &right) {
    const auto a = left->output(), b = right->output();
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i)
        if (!a[i] || !b[i] || !a[i]->fast_equals(*b[i])) return false;
    return true;
}
template<class Error, class F> void rejects(F action, int line = __builtin_LINE()) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("expected native read analysis rejection at line " + std::to_string(line));
}
LP read_query(d::Connection &connection) {
    LogicalSchema schema{{7, "key", {LogicalTypeId::BigInt}, false}, {31, "value", {LogicalTypeId::Varchar}, true}};
    auto query = test::scan_query_fixture("fixed_table", TableDefinition({"must_not_be_read.parquet"}, schema));
    query.native_blocks[0].filter = comparison_expression(">", test::query_column(query, 1, "key"), integer_expression(2));
    test::query_outputs(query, {{"first", test::query_column(query, 1, "value")},
        {"second", test::query_column(query, 1, "key")}, {"repeat", test::query_column(query, 1, "value")}});
    return build_catalyst_query(connection, query);
}
c::PlanningBorrow<const c::Window> ranking_window(d::Connection &connection,const LP &input,
        bool partitioned=false,bool raw=false,bool wrong_frame=false) {
    const auto key=input->output().back();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
    const auto order=compiler.bind_order(planning_node<c::SortOrder>(key,c::SortDirection::ascending(),c::NullOrdering::nulls_first()));
    c::PlanningBorrow<const c::RankingWindowFunction> function=planning_node<c::RowNumber>();
    if(!raw)function=bind_native_ranking_window(connection,function);
    auto frame=planning_node<c::SpecifiedWindowFrame>(wrong_frame?c::RangeFrame:c::RowFrame,
        planning_node<c::UnboundedPreceding>(),planning_node<c::CurrentRow>());
    c::Expression::Children partitions;if(partitioned)partitions.push_back(key);
    auto spec=planning_node<c::WindowSpecDefinition>(partitions,c::SortOrder::Ordering{order},frame);
    auto expression=planning_node<c::WindowExpression>(function,spec);
    return planning_node<c::Window>(c::Window::WindowExpressions{planning_node<c::Alias>(expression,"ranking")},
        partitions,c::SortOrder::Ordering{order},input);
}
class PretendRankingDefinition final : public c::NativeRankingWindowDefinition {
    using GCArgs=std::tuple<c::QualifiedNative<d::LogicalType>>;
    friend struct c::NodeFactory<PretendRankingDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &) { return {c::qualify_native(d::LogicalType(d::LogicalType::BIGINT))}; }
public:
    PretendRankingDefinition(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept
        :NativeRankingWindowDefinition(access),fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override {NativeRankingWindowDefinition::Trace(visitor);fields_.Trace(visitor);}
    c::RankingWindowKind kind() const override { return c::RankingWindowKind::RowNumber; }
    const d::LogicalType &result_type() const override { return fields_.get<0>().get(); }
    bool deterministic() const override { return true; }
    bool throwable() const override { return false; }
    bool equals(const c::NativeRankingWindowDefinition &) const override { return true; }
    size_t hash_code() const override { return 0; }
private:
    c::PlanningFields<c::QualifiedNative<d::LogicalType>> fields_;
};
void hash_window_profile(d::Connection &connection) {
    const auto input=read_query(connection);const auto prototype=ranking_window(connection,input);
    const auto alias=planning_cast<const c::Alias>(prototype->window_expressions().front());
    const auto expression=planning_cast<const c::WindowExpression>(alias->child());
    const auto make=[&](c::Expression::Children partitions,const LP &child) {
        auto spec=planning_node<c::WindowSpecDefinition>(partitions,prototype->order_spec(),expression->window_spec()->frame_specification());
        return planning_node<c::Window>(c::Window::WindowExpressions{planning_node<c::Alias>(
            planning_node<c::WindowExpression>(expression->window_function(),spec),"hash_rank")},partitions,prototype->order_spec(),child);
    };
    for(bool tuple:{false,true}) {
        c::Expression::Children partitions{input->output()[0]};if(tuple)partitions.push_back(input->output()[1]);
        auto hash=planning_node<c::RepartitionByExpression>(partitions,input,4);
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(input->output()));
        c::SortOrder::Ordering orders;
        for(const auto &key:partitions)orders.push_back(compiler.bind_order(planning_node<c::SortOrder>(key,c::SortDirection::ascending())));
        const auto prototype_orders=prototype->order_spec();
        orders.insert(orders.end(),prototype_orders.begin(),prototype_orders.end());
        const auto typed=make(partitions,planning_node<c::Sort>(orders,false,hash));
        const auto upper=planning_node<c::Project>(c::Project::ProjectList{typed->output().back()},typed);
        validate_native_analyzer_read_plan(connection,typed);validate_native_analyzer_read_plan(connection,upper);
        check(!typed->analyzed() && !upper->analyzed(),"Hash Window proof impersonated Analyzer authority");
        auto wrong=partitions;wrong[0]=input->output()[1];
        const auto differently_partitioned = make(partitions,
            planning_node<c::RepartitionByExpression>(wrong, input, 4));
        validate_native_analyzer_read_plan(connection, differently_partitioned);
        check(same_output(differently_partitioned->child(), input) &&
              differently_partitioned->partition_spec() == partitions &&
              !differently_partitioned->analyzed(),
            "Window admission leaves its distribution requirement to physical preparation");
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,
            make({planning_node<c::Literal>(d::Value::BIGINT(1))},input));});
        const auto single_bucket = make(partitions, planning_node<c::Repartition>(1, true, input));
        validate_native_analyzer_read_plan(connection, single_bucket);
        check(single_bucket->partition_spec() == partitions && !single_bucket->analyzed(),
            "Window admission preserves the partition specification over a single-bucket child");
    }
}
void window_profile(d::Connection &connection) {
    hash_window_profile(connection);
    const auto input=read_query(connection);
    const auto window=ranking_window(connection,input);
    validate_native_analyzer_read_plan(connection,window);
    check(window->output().size()==input->output().size()+1 && !window->analyzed() &&
        window->output().back()->data_type()==d::LogicalType::BIGINT && !window->output().back()->nullable(),
        "native Window proof changed native output type/nullability or analysis authority");
    validate_native_analyzer_read_plan(connection,planning_node<c::SubqueryAlias>("window_alias",window));
    const auto named=planning_cast<const c::Alias>(window->window_expressions().front());
    const auto analyzed=planning_cast<const c::WindowExpression>(named->child());
    const auto raw_spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},window->order_spec(),planning_node<c::UnspecifiedFrame>());
    const auto raw_expression=planning_node<c::WindowExpression>(analyzed->window_function(),raw_spec);
    const auto default_frame=planning_node<c::Window>(c::Window::WindowExpressions{
        planning_node<c::Alias>(raw_expression,"default_frame")},c::Expression::Children{},window->order_spec(),input);
    validate_native_analyzer_read_plan(connection,default_frame);
    check(planning_cast<const c::UnspecifiedFrame>(raw_expression->window_spec()->frame_specification()) &&
        !raw_expression->resolved() && !default_frame->analyzed(),
        "read qualification must not fill the actual frame or impersonate Analyzer resolution");
    const auto fake_function=planning_node<c::RowNumber>(planning_node<PretendRankingDefinition>());
    const auto fake=planning_node<c::Window>(c::Window::WindowExpressions{planning_node<c::Alias>(
        planning_node<c::WindowExpression>(fake_function,analyzed->window_spec()),"pretend")},
        c::Expression::Children{},window->order_spec(),input);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,fake);});
    const auto invalid=planning_node<c::Window>(c::Window::WindowExpressions{planning_node<c::Alias>(
        planning_node<c::WindowExpression>(c::Literal::true_literal(),analyzed->window_spec()),"not_a_window")},
        c::Expression::Children{},window->order_spec(),input);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,invalid);});
    validate_native_analyzer_read_plan(connection,ranking_window(connection,input,true));
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,input,false,true));});
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,input,false,false,true));});
    const auto group_limit=planning_node<c::WindowGroupLimit>(c::Expression::Children{},window->order_spec(),
        analyzed->window_function(),2,input);
    validate_native_analyzer_read_plan(connection, group_limit);
    check(same_output(group_limit, input) && !group_limit->analyzed(),
        "WindowGroupLimit proof preserves input output and analysis state");
    const auto computed_order = CatalystExpressionCompiler(connection, c::AttributeSeq(input->output())).bind_order(
        planning_node<c::SortOrder>(c::Literal::true_literal(), c::SortDirection::ascending()));
    const auto computed_limit = planning_node<c::WindowGroupLimit>(
        c::Expression::Children{}, c::SortOrder::Ordering{computed_order}, analyzed->window_function(), 2, input);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection, computed_limit);});
    const auto duplicate=planning_node<c::Project>(c::Project::ProjectList{input->output().back(),input->output().back()},input);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,ranking_window(connection,duplicate));});
    const auto upper=planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(window->output().back(),"kept_ranking")},window);
    const auto filtered=planning_node<c::Filter>(planning_node<c::IsNotNull>(window->output().front()),window);
    const auto chain=planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(filtered->output().back(),"renamed_ranking"),
        planning_node<c::Alias>(filtered->output().front(),"kept_input")},filtered);
    const auto qualified=planning_node<c::Project>(c::Project::ProjectList{window->output().back()},
        planning_node<c::SubqueryAlias>("inner_window",window));
    for(const LP &consumer:std::vector<LP>{upper,filtered,chain,
            planning_node<c::SubqueryAlias>("outer_window",qualified)}) {
        validate_native_analyzer_read_plan(connection,consumer);
        check(!consumer->analyzed() && !window->analyzed(),"Window consumer proof impersonated Analyzer authority");
    }
    // Raw default-frame root coverage remains above. Upper typed ingress must
    // export actual AttributeReferences, which requires its canonical frame;
    // Alias::to_attribute does not fabricate identities for unresolved children.
    const auto random_projection = planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(c::Rand::from_seed(1), "random")}, window);
    rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection, random_projection);});
    for (const LP &consumer : std::vector<LP>{
            planning_node<c::Sort>(window->order_spec(), false, window),
            planning_node<c::Repartition>(1, true, window),
            c::Limit::apply(planning_node<c::Literal>(d::Value::INTEGER(2)), window)}) {
        validate_native_analyzer_read_plan(connection, consumer);
        check(same_output(consumer, window) && !consumer->analyzed() && !window->analyzed(),
            "Window consumer proof preserves output and analysis state");
    }
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Project>(c::Project::ProjectList{fake->output().back()},fake));});
    const auto foreign=planning_node<c::AttributeReference>("foreign",d::LogicalType::BIGINT,false);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Project>(c::Project::ProjectList{foreign},window));});
}
void native_domain(d::Connection &connection) {
    auto plan = read_query(connection);
    validate_native_analyzer_read_plan(connection, plan);
    check(!plan->analyzed(), "native capability validation never marks analyzed");
    const auto limit=c::Limit::apply(planning_node<c::Literal>(d::Value::INTEGER(3)),plan);
    const auto offset=planning_node<c::Offset>(planning_node<c::Literal>(d::Value::INTEGER(1)),limit);
    validate_native_analyzer_read_plan(connection,offset);
    check(same_output(offset,plan) && !offset->analyzed(),
        "Limit/Offset capability proof preserves original output and leaves analysis authority unchanged");
    const auto shuffled = planning_node<c::Repartition>(1, true, plan);
    validate_native_analyzer_read_plan(connection, shuffled);
    check(same_output(shuffled, plan) && !shuffled->analyzed(),
        "count-one Shuffle proof preserves child Schema/ExprIds without marking analyzed");
    for (const auto &outside : std::vector<LP>{planning_node<c::Repartition>(2, true, plan),
            planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{}, plan, 1)})
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, outside); });
    const auto fields = plan->output();
    const auto hash = planning_node<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{fields[1], fields[0], fields[1]}, plan, 4);
    validate_native_analyzer_read_plan(connection, hash);
    check(same_output(hash, plan) && !hash->analyzed(), "Hash read proof changed original output/analysis state");
    const auto default_count_hash = planning_node<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{fields[0]}, plan, std::nullopt);
    validate_native_analyzer_read_plan(connection, default_count_hash);
    check(same_output(default_count_hash, plan) && !default_count_hash->analyzed(),
        "default-count Hash preserves the child output and analysis state");
    for (const auto &outside : std::vector<LP>{
            planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{fields[0]}, plan, 4097),
            planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{
                planning_node<c::SortOrder>(fields[0], c::SortDirection::ascending())}, plan, 4)})
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, outside); });
    const auto constant_hash = planning_node<c::RepartitionByExpression>(
        c::LogicalPlan::Expressions{c::Literal::true_literal()}, plan, 4);
    validate_native_analyzer_read_plan(connection, constant_hash);
    check(same_output(constant_hash, plan) && !constant_hash->analyzed(),
        "constant Hash key preserves output and analysis state");
    auto foreign_key = planning_node<c::AttributeReference>("key", d::LogicalType::BIGINT, false);
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection,
        planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{foreign_key}, plan, 4)); });
    CatalystExpressionCompiler ordering(connection,c::AttributeSeq(plan->output()));
    const auto order=ordering.bind_order(planning_node<c::SortOrder>(plan->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    const auto sorted=planning_node<c::Sort>(c::SortOrder::Ordering{order},false,plan);
    validate_native_analyzer_read_plan(connection,sorted);
    check(same_output(sorted,plan) && !sorted->analyzed(),"Sort read proof changed output identities or analysis state");
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Sort>(c::SortOrder::Ordering{planning_node<c::SortOrder>(plan->output()[0],c::SortDirection::ascending())},false,plan));});
    const auto constant_order=ordering.bind_order(planning_node<c::SortOrder>(c::Literal::true_literal(),c::SortDirection::ascending()));
    const auto constant_sort = planning_node<c::Sort>(c::SortOrder::Ordering{constant_order}, false, plan);
    validate_native_analyzer_read_plan(connection, constant_sort);
    check(same_output(constant_sort, plan) && !constant_sort->analyzed(),
        "constant Sort key preserves output and analysis state");
    auto project = planning_cast<const c::Project>(plan);
    auto input = project->child();
    auto foreign = planning_node<c::AttributeReference>("key", d::LogicalType::BIGINT, false);
    auto escaped = planning_node<c::Project>(c::Project::ProjectList{foreign}, input);
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, escaped); });
    rejects<std::invalid_argument>([&] {
        validate_native_analyzer_read_plan(connection, planning_node<c::Repartition>(1, true, escaped));
    });
    auto unknown = planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(c::UnresolvedAttribute::quoted("key"), "unresolved")}, input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection, unknown); });
    auto filter = planning_cast<const c::Filter>(input);
    auto comparison = planning_cast<const c::BinaryComparison>(filter->condition());
    auto stale = *comparison->native_binding(); stale.can_throw = !stale.can_throw;
    auto corrupted = planning_node<c::Filter>(comparison->with_native_binding(stale), filter->child());
    rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection, corrupted); });
    const auto distinct = planning_node<c::Distinct>(plan);
    validate_native_analyzer_read_plan(connection, distinct);
    check(same_output(distinct, plan) && !distinct->analyzed(),
        "Distinct proof preserves output and analysis state");
    auto same_type_cast = CatalystExpressionCompiler(connection, c::AttributeSeq(input->output())).bind_cast(
        planning_node<c::Cast>(input->output()[0], input->output()[0]->data_type()));
    const auto cast_project = planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(same_type_cast, "cast")}, input);
    validate_native_analyzer_read_plan(connection, cast_project);
    check(cast_project->output().size() == 1 &&
          cast_project->output()[0]->data_type() == input->output()[0]->data_type() &&
          !cast_project->analyzed(), "bound identity Cast preserves type and analysis state");
    auto leaf = planning_node<c::OneRowRelation>();
    validate_native_analyzer_read_plan(connection, leaf);
    check(!leaf->analyzed(), "OneRow leaf declarations are not compiled as empty-scope references");
    const LogicalSchema schema{{9, "k", {LogicalTypeId::BigInt}, false}};
    TableDefinition definition({}, schema);
    TableCatalog tables{{"left", definition}, {"right", definition}};
    for (auto kind : {NativeJoinKind::Inner, NativeJoinKind::Left, NativeJoinKind::Right, NativeJoinKind::Full}) {
        auto query = test::join_query_fixture(tables, "left", "right", kind);
        auto left = std::make_shared<BoundExpression>(*test::query_column(query, 1, "k"));
        auto right = std::make_shared<BoundExpression>(*test::query_column(query, 2, "k"));
        left->nullable = kind == NativeJoinKind::Right || kind == NativeJoinKind::Full;
        right->nullable = kind == NativeJoinKind::Left || kind == NativeJoinKind::Full;
        query.native_blocks[0].joins.back().condition = comparison_expression("=", left, right);
        test::query_outputs(query, {{"left", left}, {"right", right}});
        validate_native_analyzer_read_plan(connection, build_catalyst_query(connection, query));
    }
}
void coalesce_profile(d::Connection &connection) {
    const auto input = read_query(connection);
    for (int32_t count : {1, 2, 7}) {
        const auto plan = planning_node<c::Repartition>(count, false, input);
        validate_native_analyzer_read_plan(connection, plan);
        check(same_output(plan, input) && !plan->analyzed(),
            "Coalesce proof must retain actual output and original analysis authority");
        const auto upper = planning_node<c::Project>(c::Project::ProjectList{plan->output()[0]}, plan);
        validate_native_analyzer_read_plan(connection, upper);
        const auto filtered = planning_node<c::Filter>(planning_node<c::IsNotNull>(plan->output()[1]), plan);
        const auto chain = planning_node<c::Project>(c::Project::ProjectList{
            planning_node<c::Alias>(planning_node<c::IsNull>(filtered->output()[1]), "computed"),
            planning_node<c::Alias>(filtered->output()[0], "key")}, filtered);
        validate_native_analyzer_read_plan(connection, chain);
        rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection,
            planning_node<c::Project>(c::Project::ProjectList{
                planning_node<c::Alias>(c::Rand::from_seed(1), "random")}, plan)); });
        validate_native_analyzer_read_plan(connection,
            c::Limit::apply(planning_node<c::Literal>(d::Value::INTEGER(1)), plan));
        validate_native_analyzer_read_plan(connection, planning_node<c::Repartition>(1, false, plan));
    }
    const auto random = planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(c::Rand::from_seed(0), "random")}, input);
    const auto limit = c::Limit::apply(planning_node<c::Literal>(d::Value::INTEGER(2)), input);
    rejects<c::UnsupportedAnalysisPath>([&] { validate_native_analyzer_read_plan(connection,
        planning_node<c::Repartition>(2, false, random)); });
    for (const auto &producer : std::vector<LP>{limit, planning_node<c::OneRowRelation>(),
            planning_node<c::Repartition>(1, true, input)})
        validate_native_analyzer_read_plan(connection, planning_node<c::Repartition>(2, false, producer));
}
void expand_profile(d::Connection &connection) {
    for (const LP &seed : std::vector<LP>{read_query(connection), planning_node<c::Range>(0, 6, 1, 3),
            planning_node<c::Range>(0, 0, 1, 3), planning_node<c::OneRowRelation>()}) {
        const auto key = planning_node<c::AttributeReference>("generated", d::LogicalType::BIGINT, true);
        const auto nil = planning_node<c::Literal>(d::Value(d::LogicalType::BIGINT));
        const auto expanded = planning_node<c::Expand>(c::Expand::Projections{
            {planning_node<c::Literal>(d::Value::BIGINT(7))}, {nil}}, c::LogicalPlan::Attributes{key}, seed);
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(expanded->output()));
        const auto order = compiler.bind_order(planning_node<c::SortOrder>(key, c::SortDirection::descending()));
        for (const LP &consumer : std::vector<LP>{expanded,
                planning_node<c::Project>(c::Project::ProjectList{key}, expanded),
                planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(1)), expanded),
                planning_node<c::GlobalLimit>(planning_node<c::Literal>(d::Value::INTEGER(1)), expanded),
                planning_node<c::Sort>(c::SortOrder::Ordering{order}, false, expanded),
                planning_node<c::Repartition>(1, true, expanded),
                planning_node<c::RepartitionByExpression>(c::LogicalPlan::Expressions{key}, expanded, 2)})
            validate_native_analyzer_read_plan(connection, consumer);
        const auto zero = planning_node<c::Expand>(c::Expand::Projections(2), c::LogicalPlan::Attributes{}, seed);
        validate_native_analyzer_read_plan(connection, planning_node<c::Project>(c::Project::ProjectList{
            planning_node<c::Alias>(planning_node<c::Literal>(d::Value::BIGINT(7)), "value")},
            planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(1)), zero)));
        check(!expanded->analyzed() && !zero->analyzed(), "Expand qualification changed Analyzer authority");
        rejects<std::invalid_argument>([&] { validate_native_analyzer_read_plan(connection,
            planning_node<c::Expand>(c::Expand::Projections{{nil}},
                c::LogicalPlan::Attributes{key->with_nullability(false)}, seed)); });
        const auto limited = planning_node<c::LocalLimit>(planning_node<c::Literal>(d::Value::INTEGER(1)), expanded);
        for (const LP &input : std::vector<LP>{expanded, limited,
                planning_node<c::Sort>(c::SortOrder::Ordering{order}, false, limited)}) {
            const auto sum = bind_native_sum(connection, key)->to_aggregate_expression();
            const auto aggregate = planning_node<c::Aggregate>(
                c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{planning_node<c::Alias>(sum, "sum")}, input);
            validate_native_analyzer_read_plan(connection, aggregate);
            check(aggregate->output().size() == 1 &&
                  aggregate->output()[0]->data_type() == sum->data_type() && !aggregate->analyzed(),
                "Aggregate over Expand preserves the bound result type and analysis state");
        }
    }
}
void union_profile(d::Connection &connection) {
    const auto first=read_query(connection),second=read_query(connection);
    const auto input=planning_node<c::Union>(c::LogicalPlan::Children{first,second,first});
    validate_native_analyzer_read_plan(connection,input);
    const auto output=input->output();
    check(!input->analyzed() && output.size()==first->output().size(),"Union proof changed analysis authority/width");
    for(size_t i=0;i<output.size();++i)
        check(output[i]->expr_id()==first->output()[i]->expr_id() &&
            output[i]->nullable()==(first->output()[i]->nullable() || second->output()[i]->nullable()),
            "Union proof lost first occurrence identity or nullable merge");
    for(const auto &outside:std::vector<LP>{
            planning_node<c::Union>(c::LogicalPlan::Children{first,second},true,false),
            planning_node<c::Union>(c::LogicalPlan::Children{first,second},true,true),
            planning_node<c::Union>(c::LogicalPlan::Children{first})})
        rejects<c::UnsupportedAnalysisPath>([&]{validate_native_analyzer_read_plan(connection,outside);});
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Union>(c::LogicalPlan::Children{first,planning_node<c::OneRowRelation>()}));});
    const auto random=planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(c::Rand::from_seed(0),"random")},first);
    try { validate_native_analyzer_read_plan(connection,planning_node<c::Union>(c::LogicalPlan::Children{random,random}));
        throw std::runtime_error("nondeterministic Union branch was admitted"); }
    catch(const c::UnsupportedAnalysisPath &error) {
        check(std::string(error.what()).find("deterministic")!=std::string::npos,
            "Union must refuse Task-context-dependent P/F before expression lowering");
    }
    const auto narrow=planning_node<c::Project>(c::Project::ProjectList{second->output()[0]},second);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Union>(c::LogicalPlan::Children{first,narrow}));});
    const auto other_type=planning_node<c::Project>(c::Project::ProjectList{
        planning_node<c::Alias>(c::Literal::true_literal(),"first"),second->output()[1],second->output()[2]},second);
    rejects<std::invalid_argument>([&]{validate_native_analyzer_read_plan(connection,
        planning_node<c::Union>(c::LogicalPlan::Children{first,other_type}));});
}
// Metadata collaborators only. No view/catalog lookup is fabricated by the
// read query, and no testing Analyzer stage or checker replaces the real one.
class Session final : public c::SessionCatalog {
    struct GCArgs {BaseGCArgs base;};
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(c::PlanningOwnerAccess &access) {
        return {prepare_base(access,planning_node<c::SimpleFunctionRegistry>())};
    }
public:
    Session(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept:SessionCatalog(access,std::move(args.base)) {}
    std::string get_current_database() const override { return "default"; }
    void set_current_database(const std::string &) const override { throw std::logic_error("not used"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override { throw std::logic_error("not used"); }
};
class Plugin final : public c::CatalogPlugin {
    using GCArgs=std::tuple<>;
    friend struct c::NodeFactory<Plugin>;
    static GCArgs prepare(c::PlanningOwnerAccess &) {return {};}
public:
    Plugin(c::PlanningOwnerAccess &access,GCArgs &&) noexcept:CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("not used"); }
    std::string name() const override { return "spark_catalog"; }
};
class Handler final : public c::HintErrorHandler {
    using GCArgs=std::tuple<>;
    friend struct c::NodeFactory<Handler>;
    static GCArgs prepare(c::PlanningOwnerAccess &) {return {};}
public:
    Handler(c::PlanningOwnerAccess &access,GCArgs &&) noexcept:HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &, const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &, const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &, const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
class LateUnsupported final : public c::Rule<c::LogicalPlan> {
    using GCArgs=std::tuple<std::string>;
    friend struct c::NodeFactory<LateUnsupported>;
    static GCArgs prepare(c::PlanningOwnerAccess &) {return {"NativeReadPostHocProbe"};}
public:
    LateUnsupported(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept:Rule(access,std::move(std::get<0>(args)),true) {}
    Ptr apply(const Ptr &plan) const override { return planning_node<c::Repartition>(2, true, plan); }
};
class AnalyzerHost final : public c::Analyzer {
    using Rules=std::vector<c::PlanningBorrow<const c::Rule<c::LogicalPlan>>>;
    using StoredRules=c::FieldCodec<Rules>::Stored;
    struct GCArgs {BaseGCArgs base;std::tuple<StoredRules> fields;};
    friend struct c::NodeFactory<AnalyzerHost>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::PlanningBorrow<const c::CatalogManager> manager,c::AnalyzerSettings settings) {
        return {prepare_base(access,manager,std::move(settings)),{c::FieldCodec<Rules>::store(access,{})}};
    }
public:
    AnalyzerHost(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {Analyzer::Trace(visitor);fields_.Trace(visitor);}
    std::vector<Batch> source_batches() const { return c::Analyzer::batches(); }
    void set_after(Rules after) const {auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<Rules>::store(access,std::move(after));}
    Rules post_hoc_resolution_rules() const override {auto access=c::CurrentAccess::get();return c::FieldRead<StoredRules>::read(access,fields_.get<0>());}
protected:
    bool is_view(const std::vector<std::string> &) const override { throw c::UnsupportedAnalysisPath("test has no view lookup"); }
private:
    mutable c::PlanningFields<StoredRules> fields_;
};
class ProofCalls final : public lemo::execution::PlanningHeapObject {
    using GCArgs=std::tuple<int>;
    friend struct c::NodeFactory<ProofCalls>;
    static GCArgs prepare(c::PlanningOwnerAccess &) {return {0};}
public:
    ProofCalls(c::PlanningOwnerAccess &access,GCArgs &&args) noexcept:PlanningHeapObject(access),fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override {PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
    void increment() const {++fields_.get<0>();}
    int value() const {return fields_.get<0>();}
private:
    mutable c::PlanningFields<int> fields_;
};
using Names=c::PlanningClosure<bool(const std::string &,const std::string &)>;
Names names() {
    auto access=c::CurrentAccess::get();
    return Names::make(access,std::tuple<>{},[](c::PlanningOwnerAccess &,const std::tuple<> &,const std::string &left,const std::string &right) {
        return d::Identifier(left)==d::Identifier(right);
    });
}
void original_analyzer(d::DuckDB &,const NativePlanningConnection &owner) {
    auto &connection = *owner.get();
    test::initialize_planner_conf();
    const auto conf_lease=c::NativeSQLConfLease::create();
    const auto conf=conf_lease.get();
    sql::internal::SQLConf::with_existing_conf(conf,[&] {
        auto manager = planning_node<c::CatalogManager>(planning_node<Plugin>(), planning_node<Session>());
        for (bool ansi : {false, true}) {
            conf->set_conf_string("spark.sql.ansi.enabled", ansi ? "true" : "false");
            auto checks=planning_node<ProofCalls>();
            auto access=c::CurrentAccess::get();
            auto settings=make_native_read_analyzer_settings(access,owner,manager,planning_node<Handler>(),conf_lease,names());
            auto native_values=settings.resolution_services->values();
            auto actual_proof=native_values.validate_read_plan;
            using Proof=decltype(actual_proof);
            using Captures=std::tuple<Proof,c::PlanningBorrow<const ProofCalls>>;
            native_values.validate_read_plan=Proof::make(access,Captures{actual_proof,checks},
                [](c::PlanningOwnerAccess &,const Captures &captured,const LP &plan) {
                    std::get<1>(captured)->increment();std::get<0>(captured)(plan);
                });
            auto native=planning_node<c::AnalyzerResolutionServices>(std::move(native_values));
            settings.resolution_services = native;
            // These optional rule/test checks are off. The actual input/output
            // capability proof must still run unconditionally twice per execution.
            settings.rule_executor.testing = false;
            settings.rule_executor.full_validation = false;
            settings.rule_executor.lightweight_validation = false;
            settings.rule_executor.lightweight_validation_provider = {};
            auto analyzer=planning_node<AnalyzerHost>(manager, settings);
            const auto batches = analyzer->source_batches();
            auto resolution = std::find_if(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "Resolution"; });
            check(resolution != batches.end() && resolution->strategy.kind == AnalyzerHost::Strategy::Kind::FixedPoint &&
                resolution->strategy.error_on_exceed && resolution->strategy.max_iterations_setting == std::optional<std::string>("spark.sql.analyzer.maxIterations"),
                "original Resolution FixedPoint contract retained");
            auto references = std::find_if(resolution->rules.begin(), resolution->rules.end(), [](const auto &rule) {
                return rule->rule_name() == "org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveReferences";
            });
            check(references != resolution->rules.end() && std::next(references) != resolution->rules.end() &&
                (*std::next(references))->rule_name() == "org.apache.spark.sql.catalyst.analysis.ResolveLateralColumnAliasReference",
                "source ResolveReferences/LCA adjacency preserved");
            check(std::none_of(batches.begin(), batches.end(), [](const auto &batch) { return batch.name == "UDF"; }),
                "empty UDF batch is filtered");
            const auto dml = std::find_if(batches.begin(), batches.end(), [](const auto &batch) {
                return batch.name == "DML rewrite";
            });
            check(dml != batches.end() && dml->rules.size() == 2 &&
                dml->rules[0]->rule_name() == "org.apache.spark.sql.catalyst.analysis.RewriteUpdateTable" &&
                dml->rules[1]->rule_name() == "org.apache.spark.sql.catalyst.analysis.RewriteMergeIntoTable",
                "DML rewrite retains the registered Update and Merge rules");
            auto plan = read_query(connection); auto tracker=planning_node<c::QueryPlanningTracker>();
            check(!plan->analyzed(), "adapter does not pre-mark analyzed");
            auto analyzed = analyzer->execute_and_check(plan, *tracker);
            check(analyzed->analyzed() && checks->value() == 2, "real default Analyzer and CheckAnalysis complete after unconditional pre/post proof");
            check(analyzer->execute_and_check(analyzed, *tracker) == analyzed && checks->value() == 3, "analyzed fast path retains original object without re-executing batches but still proves native capability");
            auto invalid = planning_node<c::Repartition>(2, true, read_query(connection));
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer->execute_and_check(invalid, *tracker); });
            check(checks->value() == 4 && !invalid->analyzed(), "pre-proof refuses outside-domain input before any successful analysis");
            auto corrupted=planning_node<AnalyzerHost>(manager, settings); corrupted->set_after({planning_node<LateUnsupported>()});
            auto original = read_query(connection);
            rejects<c::UnsupportedAnalysisPath>([&] { corrupted->execute_and_check(original, *tracker); });
            check(checks->value() == 6 && !original->analyzed(), "post-proof catches unsupported extension output before CheckAnalysis can mark success");
            // These deliberately forged markers are negative fixtures: the
            // native proof must reject them instead of using a marker as authority.
            auto marked_outside = planning_node<c::Repartition>(2, true, read_query(connection));
            marked_outside->set_analyzed();
            rejects<c::UnsupportedAnalysisPath>([&] { analyzer->execute_and_check(marked_outside, *tracker); });
            auto fresh_project = planning_cast<const c::Project>(read_query(connection));
            auto fresh_filter = planning_cast<const c::Filter>(fresh_project->child());
            auto bound = planning_cast<const c::BinaryComparison>(fresh_filter->condition());
            auto stale_binding = *bound->native_binding(); stale_binding.can_throw = !stale_binding.can_throw;
            auto marked_stale = planning_node<c::Project>(fresh_project->project_list().to_vector(),
                planning_node<c::Filter>(bound->with_native_binding(stale_binding), fresh_filter->child()));
            marked_stale->set_analyzed();
            rejects<std::invalid_argument>([&] { analyzer->execute_and_check(marked_stale, *tracker); });
            check(checks->value() == 8, "analyzed markers cannot hide outside-domain plans or stale backend bindings");
            auto direct_input = read_query(connection);
            const auto before_direct = checks->value();
            auto direct = analyzer->execute(direct_input);
            check(checks->value() == before_direct + 2 && !direct->analyzed(),
                "direct execute runs unconditional pre/post proof and leaves analysis marking to CheckAnalysis");
            using IdentifierPlan = c::PlanWithUnresolvedIdentifier;
            const auto identifier_input = planning_node<c::OneRowRelation>();
            const auto identifier_text = planning_node<c::Literal>(d::Value(std::string("schema.\"part.name\"")));
            const auto builder = IdentifierPlan::PlanBuilder::make(access, std::tuple<>{},
                [](c::PlanningOwnerAccess &, const std::tuple<> &, const std::vector<std::string> &parts,
                        const c::LogicalPlan::Children &children) -> LP {
                    check(parts == std::vector<std::string>{"schema", "part.name"},
                        "native IDENTIFIER parser must keep the quoted part together");
                    return children.at(0);
                });
            const auto dynamic_identifier = planning_node<IdentifierPlan>(identifier_text,
                c::LogicalPlan::Children{identifier_input}, builder);
            check(bool(planning_cast<const c::OneRowRelation>(analyzer->execute(dynamic_identifier))),
                "native Analyzer lowers a qualified identifier wrapper to its builder output");
            rejects<std::invalid_argument>([&] {
                analyzer->execute(planning_node<IdentifierPlan>(planning_node<c::Literal>(d::Value::INTEGER(1)),
                    c::LogicalPlan::Children{identifier_input}, builder));
            });
            const auto rejected_builder = IdentifierPlan::PlanBuilder::make(access, std::tuple<>{},
                [](c::PlanningOwnerAccess &access, const std::tuple<> &, const std::vector<std::string> &,
                        const c::LogicalPlan::Children &children) -> LP {
                    return c::NodeFactory<c::Repartition>::make(access, 2, true, children.at(0));
                });
            rejects<c::UnsupportedAnalysisPath>([&] {
                analyzer->execute(planning_node<IdentifierPlan>(identifier_text,
                    c::LogicalPlan::Children{identifier_input}, rejected_builder));
            });
            const auto sort_input=read_query(connection);
            const auto bound_order=CatalystExpressionCompiler(connection,c::AttributeSeq(sort_input->output())).bind_order(
                planning_node<c::SortOrder>(sort_input->output()[0],c::SortDirection::ascending(),c::NullOrdering::nulls_last()));
            const auto sorted=analyzer->execute_and_check(planning_node<c::Sort>(c::SortOrder::Ordering{bound_order},false,sort_input),*tracker);
            check(sorted->analyzed() && planning_cast<const c::Sort>(sorted),
                "real default Analyzer/CheckAnalysis did not consume its native ordering capability");
            check(bool(settings.check_analysis.set_operation_types_compatible) &&
                settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::BIGINT,c::SetOperationTypeCheck::Union) &&
                !settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::INTEGER,c::SetOperationTypeCheck::Union),
                "Union compatibility must consume aligned native types without widening");
            rejects<c::UnsupportedAnalysisPath>([&] {
                settings.check_analysis.set_operation_types_compatible(d::LogicalType::BIGINT,d::LogicalType::BIGINT,c::SetOperationTypeCheck::Other);
            });
            const auto union_first=read_query(connection), union_second=read_query(connection);
            const auto union_input=planning_node<c::Union>(c::LogicalPlan::Children{union_first,union_second,union_first});
            const auto analyzed_union=analyzer->execute_and_check(union_input,*tracker);
            check(analyzed_union->analyzed() && planning_cast<const c::Union>(analyzed_union) &&
                analyzed_union->output().size()==union_first->output().size(),
                "real default Analyzer/CheckAnalysis did not consume its native Union compatibility capability");
            const auto coalesce_input = planning_node<c::Repartition>(2, false, read_query(connection));
            const auto analyzed_coalesce = analyzer->execute_and_check(coalesce_input, *tracker);
            const auto coalesce = planning_cast<const c::Repartition>(analyzed_coalesce);
            check(coalesce && !coalesce->shuffle() && coalesce->num_partitions() == 2 &&
                analyzed_coalesce->analyzed() && same_output(coalesce, coalesce->child()),
                "real default Analyzer must retain actual narrow Coalesce output/count");
            auto no_union_settings=settings;
            no_union_settings.check_analysis.set_operation_types_compatible={};
            auto no_union_capability=planning_node<AnalyzerHost>(manager,no_union_settings);
            rejects<c::UnsupportedAnalysisPath>([&] {
                no_union_capability->execute_and_check(planning_node<c::Union>(
                    c::LogicalPlan::Children{read_query(connection),read_query(connection)}),*tracker);
            });
            auto missing_values=native->values();missing_values.validate_read_plan={};
            auto missing=planning_node<c::AnalyzerResolutionServices>(std::move(missing_values));
            settings.resolution_services = missing;
            auto no_proof=planning_node<AnalyzerHost>(manager, settings);
            rejects<c::UnsupportedAnalysisPath>([&] { no_proof->execute(read_query(connection)); });
            for (bool single_pass : {false, true}) {
                auto unsupported_settings = settings;
                unsupported_settings.resolution_services = native;
                unsupported_settings.hybrid_analyzer.single_pass_resolver_enabled = single_pass;
                unsupported_settings.hybrid_analyzer.dual_run_enabled = !single_pass;
                auto other_path=planning_node<AnalyzerHost>(manager, unsupported_settings);
                auto outside = planning_node<c::Distinct>(planning_node<c::OneRowRelation>());
                rejects<c::UnsupportedAnalysisPath>([&] { other_path->execute_and_check(outside, *tracker); });
                check(!outside->analyzed(), "unqualified Hybrid path cannot publish analysis success");
                auto marked = read_query(connection); marked->set_analyzed();
                rejects<c::UnsupportedAnalysisPath>([&] { other_path->execute_and_check(marked, *tracker); });
                rejects<c::UnsupportedAnalysisPath>([&] { other_path->execute(read_query(connection)); });
                unsupported_settings.resolution_services = missing;
                auto missing_other_path=planning_node<AnalyzerHost>(manager, unsupported_settings);
                rejects<c::UnsupportedAnalysisPath>([&] { missing_other_path->execute_and_check(outside, *tracker); });
            }
            settings.resolution_services = {};
            auto old_default=planning_node<AnalyzerHost>(manager, settings);
            rejects<c::UnsupportedAnalysisPath>([&] { old_default->source_batches(); });
        }
    });
}
void intersect_distinct_compatibility(NativePlanningConnection owner) {
    test::initialize_planner_conf();
    const auto conf = c::NativeSQLConfLease::create();
    sql::internal::SQLConf::with_existing_conf(conf.get(), [&] {
        auto access = c::CurrentAccess::get();
        const auto manager = planning_node<c::CatalogManager>(planning_node<Plugin>(), planning_node<Session>());
        const auto settings = make_native_read_analyzer_settings(access, owner, manager, planning_node<Handler>(), conf, names());
        const auto analyzer = planning_node<AnalyzerHost>(manager, settings);
        const auto tracker = planning_node<c::QueryPlanningTracker>();
        auto &connection = *owner.get();
        const auto left = read_query(connection), right = read_query(connection);
        const auto analyzed = analyzer->execute_and_check(planning_node<c::Intersect>(left, right, false), *tracker);
        check(analyzed->analyzed() && planning_cast<const c::Intersect>(analyzed),
            "real Analyzer must retain aligned INTERSECT DISTINCT for the optimizer");
        check(!settings.check_analysis.set_operation_types_compatible(
            d::LogicalType::BIGINT, d::LogicalType::INTEGER, c::SetOperationTypeCheck::IntersectDistinct),
            "INTERSECT DISTINCT must reject unaligned native types");
        const auto intersect_all = analyzer->execute_and_check(planning_node<c::Intersect>(left, right, true), *tracker);
        const auto intersect_all_node = planning_cast<const c::Intersect>(intersect_all);
        check(intersect_all->analyzed() && intersect_all_node && intersect_all_node->is_all(),
            "real Analyzer must retain aligned INTERSECT ALL and its multiplicity");
        const auto except = analyzer->execute_and_check(planning_node<c::Except>(left, right, false), *tracker);
        check(except->analyzed() && planning_cast<const c::Except>(except),
            "real Analyzer must retain aligned EXCEPT DISTINCT for the optimizer");
        check(!settings.check_analysis.set_operation_types_compatible(
            d::LogicalType::BIGINT, d::LogicalType::INTEGER, c::SetOperationTypeCheck::ExceptDistinct),
            "EXCEPT DISTINCT must reject unaligned native types");
        const auto except_all = analyzer->execute_and_check(planning_node<c::Except>(left, right, true), *tracker);
        const auto except_all_node = planning_cast<const c::Except>(except_all);
        check(except_all->analyzed() && except_all_node && except_all_node->is_all(),
            "real Analyzer must retain aligned EXCEPT ALL and its multiplicity");
        for (auto operation : {c::SetOperationTypeCheck::IntersectAll, c::SetOperationTypeCheck::ExceptAll}) {
            check(!settings.check_analysis.set_operation_types_compatible(
                    d::LogicalType::BIGINT, d::LogicalType::INTEGER, operation),
                "ALL set operations must reject unaligned native types");
        }
    });
}
void union_compatibility_lifetime(lemo::execution::PlanningHeapHost &heap,d::DuckDB &database) {
    std::weak_ptr<d::Connection> weak_connection;
    using Compatibility=decltype(c::CheckAnalysisSettings::set_operation_types_compatible);
    lemo::execution::PlanningRoot<typename Compatibility::State> retained;
    const auto conf=c::NativeSQLConfLease::create();
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        sql::internal::SQLConf::with_existing_conf(conf.get(),[&] {
            auto manager=planning_node<c::CatalogManager>(planning_node<Plugin>(),planning_node<Session>());
            auto isolated=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
            weak_connection=isolated.get();
            auto settings=make_native_read_analyzer_settings(access,isolated,manager,planning_node<Handler>(),conf,names());
            retained=access.export_root(settings.check_analysis.set_operation_types_compatible.state());
        });
    });
    heap.collect();
    heap.invoke([&](c::PlanningOwnerAccess &access) {
        Compatibility compatibility(access.borrow(retained));
        check(!weak_connection.expired() && compatibility(d::LogicalType::BIGINT,d::LogicalType::BIGINT,c::SetOperationTypeCheck::Union),
            "standalone Union compatibility callback must retain its actual native connection");
    });
    retained={};
    heap.collect();
    heap.invoke([&](c::PlanningOwnerAccess &) {
        check(weak_connection.expired(),"Union compatibility callback must release its native connection");
    });
}

} // namespace

TEST(AnalyzerRead, NativeDomain) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        native_domain(*connection.get());
    });
    heap.close();
}

TEST(AnalyzerRead, WindowProfile) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        window_profile(*connection.get());
    });
    heap.close();
}

TEST(AnalyzerRead, UnionProfile) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        union_profile(*connection.get());
    });
    heap.close();
}

TEST(AnalyzerRead, CoalesceProfile) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        coalesce_profile(*connection.get());
    });
    heap.close();
}

TEST(AnalyzerRead, ExpandProfile) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        expand_profile(*connection.get());
    });
    heap.close();
}

TEST(AnalyzerRead, OriginalAnalyzer) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        original_analyzer(database, connection);
    });
    heap.close();
}

TEST(AnalyzerRead, UnionCompatibilityLifetime) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    union_compatibility_lifetime(heap, database);
    heap.close();
}

TEST(AnalyzerRead, IntersectDistinctCompatibility) {
    d::DuckDB database(nullptr);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](c::PlanningOwnerAccess &) {
        auto connection = NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        intersect_distinct_compatibility(connection);
    });
    heap.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    if (argc == 2) {
        const std::string mode = argv[1];
        if (mode == "--intersect-distinct") {
            testing::GTEST_FLAG(filter) = "AnalyzerRead.IntersectDistinctCompatibility";
        } else {
            return 1;
        }
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) = "*-AnalyzerRead.IntersectDistinctCompatibility";
    }
    return RUN_ALL_TESTS();
}
