#include "gtest_runner.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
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
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/range_exec.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include <iostream>
#include "managed_physical_fixture.hpp"

namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using PP = e::SparkPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Function> void rejects(Function function, const std::string &expected) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(expected) != std::string::npos, "unexpected rejection category");
        return;
    }
    throw std::runtime_error("expected native preparation rejection: " + expected);
}
// No backend or data computation: future scans may supply an opaque leaf while
// keeping their native input proof in Stage/Task lowering.
class Input final : public e::LeafExecNode {
    using StoredAttrs = c::FieldCodec<Attributes>::Stored;
    using StoredHidden = c::FieldCodec<std::vector<c::AnyTreeNode::AnyPtr>>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredHidden> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attributes output, c::PartitioningPtr partitioning = {}, std::vector<c::AnyTreeNode::AnyPtr> hidden = {}) {
        if (!partitioning) partitioning = make<c::UnknownPartitioning>(4);
        return {prepare_base(access), {c::FieldCodec<Attributes>::store(access, output), access.member(partitioning), c::FieldCodec<std::vector<c::AnyTreeNode::AnyPtr>>::store(access, hidden)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    std::vector<c::AnyTreeNode::AnyPtr> inner_children() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredHidden>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "NativePreparationInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input is leaf"); return make<Input>(output(), output_partitioning(), inner_children()); }
    Ptr copy_with_expressions(Expressions expressions) const override { check(expressions.empty(), "input expression fields"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input = static_cast<const Input &>(other);
        return output() == input.output() && output_partitioning() == input.output_partitioning() && inner_children() == input.inner_children();
    }
    size_t parameter_hash() const override { return output().size(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("metadata input has no Task backend"); }
private:
    c::PlanningFields<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredHidden> fields_;
};
class UnknownUnary final : public e::UnaryExecNode {
    struct GCArgs { GCBase base; };
    friend struct c::NodeFactory<UnknownUnary>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PP child) { return {prepare_base(access, child)}; }
public:
    UnknownUnary(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryExecNode(access, std::move(args.base)) {}
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "UnknownJvmOperatorFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return make<UnknownUnary>(children.at(0)); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "unknown expression fields"); return copy_with_children(Children(children().begin(), children().end()));
    }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("unknown node cannot execute"); }
};
class HiddenExpression final : public c::LeafLike<c::Expression> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const c::AnyTreeNode>, bool> fields; };
    friend struct c::NodeFactory<HiddenExpression>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::AnyTreeNode::AnyPtr hidden = {}, bool python = false) {
        return {capture_origin(), prepare_children(access, {}), {access.member(hidden), python}};
    }
public:
    HiddenExpression(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    std::vector<c::AnyTreeNode::AnyPtr> inner_children() const override {
        return hidden() ? std::vector<c::AnyTreeNode::AnyPtr>{hidden()} : std::vector<c::AnyTreeNode::AnyPtr>{};
    }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "HiddenPreparationExpressionFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "hidden expression is leaf"); return make<HiddenExpression>(hidden(), python());
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &expression = static_cast<const HiddenExpression &>(other);
        return hidden() == expression.hidden() && python() == expression.python();
    }
    size_t parameter_hash() const override { return python(); }
    std::vector<c::TreePattern> node_patterns() const override {
        return python() ? std::vector<c::TreePattern>{c::TreePattern::PYTHON_UDF} : std::vector<c::TreePattern>{};
    }
private:
    c::AnyTreeNode::AnyPtr hidden() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    bool python() const { return fields_.get<1>(); }
    c::PlanningFields<cppgc::Member<const c::AnyTreeNode>, bool> fields_;
};
class PhysicalSubqueryExpression final : public c::LeafLike<c::PlanExpression<e::SparkPlan>> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const e::SparkPlan>, c::ExprId> fields; };
    friend struct c::NodeFactory<PhysicalSubqueryExpression>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, PlanPtr plan, c::ExprId id = c::ExprId::new_expr_id()) {
        return {capture_origin(), prepare_children(access, {}), {access.member(plan), id}};
    }
public:
    PhysicalSubqueryExpression(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafLike::Trace(visitor); fields_.Trace(visitor); }
    PlanPtr plan() const override { return c::CurrentAccess::get().local(fields_.get<0>()); }
    c::ExprId expr_id() const override { return fields_.get<1>(); }
    e::PlanningBorrow<const c::PlanExpression<e::SparkPlan>> with_new_plan(PlanPtr plan) const override {
        return make<PhysicalSubqueryExpression>(std::move(plan), expr_id());
    }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "PhysicalSubqueryPreparationFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "physical subquery expression is leaf");
        return make<PhysicalSubqueryExpression>(plan(), expr_id());
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &expression = static_cast<const PhysicalSubqueryExpression &>(other);
        return plan() == expression.plan() && expr_id() == expression.expr_id();
    }
    size_t parameter_hash() const override { return expr_id().hash_code(); }
private:
    c::PlanningFields<cppgc::Member<const e::SparkPlan>, c::ExprId> fields_;
};
auto key(const char *name) { return make<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto order(const c::Expression::Ptr &key) {
    return make<c::SortOrder>(key, c::SortDirection::ascending());
}
auto input(const e::SparkPlan::Attributes &attributes) {
    auto result = make<Input>(attributes);
    result->set_logical_link(make<c::LocalRelation>(attributes));
    return result;
}
PP prepare(PP plan, const e::NativeBatchPreparationOptions &options = {}) {
    return e::prepare_native_batch_plan(plan, options);
}
void source_order_and_required_preparation() {
    const auto rules = e::build_native_batch_preparations();
    const std::vector<std::string> names = {"RemoveRedundantProjects", "exchange.EnsureRequirements",
        "InsertSortForLimitAndOffset", "ReplaceHashWithSortAgg", "RemoveRedundantSorts",
        "RemoveRedundantWindowGroupLimits"};
    check(rules.size() == names.size(), "fixed native preparation contains six actual rules");
    for (size_t i = 0; i < rules.size(); ++i)
        check(rules[i]->rule_name() == "org.apache.spark.sql.execution." + names[i], "source preparation rule order");
    auto k = key("k"); auto scan = input({k});
    check(prepare(scan) == scan && scan->output_partitioning()->num_partitions() == 4,
        "opaque source remains parallel and is not implicitly gathered");
    e::NativeBatchPreparationOptions options;
    options.requirements.num_shuffle_partitions = 7;
    options.requirements.default_num_shuffle_partitions = 7;
    options.remove_redundant_projects = false;
    options.ordering_aware_limit_offset = false;
    options.replace_hash_with_sort_aggregate = false;
    options.remove_redundant_sorts = false;
    options.remove_redundant_window_group_limits = false;
    options.optimize_out_repartition = false;
    auto sort = make<e::SortExec>(c::SortOrder::Ordering{order(k)}, true, scan);
    rejects([&] { e::validate_native_batch_preparation_output(sort, options); }, "unmet distribution");
    const auto prepared = cast<e::SortExec>(prepare(sort, options));
    const auto exchange = cast<e::exchange::ShuffleExchangeExec>(prepared->child());
    check(exchange && bool(cast<c::RangePartitioning>(exchange->output_partitioning())) &&
        exchange->output_partitioning()->num_partitions() == 7,
        "disabled optional optimizations retain mandatory global range distribution");
    check(e::exchange::ValidateRequirements::validate(*prepared), "prepared global order satisfies physical requirements");
}
void join_and_limit_requirements() {
    auto l = key("l"), r = key("r");
    auto left = input({l}), right = input({r});
    auto join = make<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{l},
        e::SparkPlan::Expressions{r}, make<c::Inner>(), std::nullopt, left, right);
    e::NativeBatchPreparationOptions options;
    options.requirements.num_shuffle_partitions = 6;
    options.requirements.default_num_shuffle_partitions = 6;
    const auto prepared = prepare(join, options);
    for (const auto &child : prepared->children()) {
        const auto sort = cast<e::SortExec>(child);
        check(sort && !sort->global(), "join preparation installs required local sorting");
        const auto shuffle = cast<e::exchange::ShuffleExchangeExec>(sort->child());
        check(shuffle && shuffle->output_partitioning()->num_partitions() == 6,
            "join requirements install compatible six-way shuffle inputs");
    }
    auto sorted = make<e::SortExec>(c::SortOrder::Ordering{order(l)}, true, left);
    sorted->set_logical_link(make<c::Sort>(c::SortOrder::Ordering{order(l)}, true, left->logical_link()));
    auto limit = make<e::GlobalLimitExec>(5, sorted, 1);
    const auto limited = cast<e::GlobalLimitExec>(prepare(limit, options));
    const auto restored = cast<e::SortExec>(limited->child());
    check(restored && !restored->global(), "limit ordering compensation runs after required Single shuffle");
    const auto gathered = cast<e::exchange::ShuffleExchangeExec>(restored->child());
    check(gathered && bool(cast<c::SinglePartition>(gathered->output_partitioning())),
        "global limit retains its necessary Single input contract");
}
void computed_join_key_at_shuffle() {
    const auto left_key = make<c::AttributeReference>("left_key", d::LogicalType::INTEGER, true);
    const auto right_key = key("right_key"), other_right_key = key("other_right_key");
    const auto computed = make<c::AssertNotNull>(left_key);
    check(computed->resolved() && computed->deterministic() && computed->throwable(),
        "fixture requires a deterministic key which may fail");
    const auto left = input({left_key});
    const auto right = input({right_key, other_right_key});
    const auto join = make<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{computed, computed},
        e::SparkPlan::Expressions{right_key, other_right_key}, make<c::Inner>(), std::nullopt, left, right);
    check(e::prepare_native_expression_keys(join) == join &&
        e::prepare_native_shuffle_join_keys(join) == join,
        "potentially failing key must not move ahead of a Join without a Shuffle");
    const auto existing_hash = make<c::HashPartitioning>(e::SparkPlan::Expressions{computed, computed}, 2);
    const auto existing_exchange = make<e::exchange::ShuffleExchangeExec>(existing_hash, left);
    const auto existing_join = join->with_new_children({existing_exchange, right});
    const auto existing_output = cast<e::ProjectExec>(e::prepare_native_expression_keys(existing_join));
    check(bool(existing_output), "existing common route must be prepared with its Join");
    const auto existing_prepared = cast<e::joins::SortMergeJoinExec>(existing_output->child());
    check(existing_prepared && bool(cast<e::exchange::ShuffleExchangeExec>(existing_prepared->left())),
        "existing Shuffle must stay visible to Join requirements");
    const auto prepared = prepare(join);
    const auto output = cast<e::ProjectExec>(prepared);
    check(output && output->output() == join->output(), "hidden routing key leaked into the Join output");
    const auto routed_join = cast<e::joins::SortMergeJoinExec>(output->child());
    check(bool(routed_join), "prepared plan lost SortMergeJoin");
    const auto sorted = cast<e::SortExec>(routed_join->left());
    check(bool(sorted), "computed key lost the required local Sort");
    const auto shuffled = cast<e::exchange::ShuffleExchangeExec>(sorted->child());
    check(shuffled && shuffled->shuffle_origin() == e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS,
        "computed key did not retain the required Shuffle");
    const auto projected = cast<e::ProjectExec>(shuffled->child());
    check(projected && projected->child() == left, "computed key must be evaluated at the Shuffle input");
    const auto alias = cast<c::Alias>(projected->project_list().back());
    const auto route = cast<c::HashPartitioning>(shuffled->output_partitioning());
    check(alias && alias->child()->fast_equals(*computed) && route &&
        projected->output().size() == left->output().size() + 1 &&
        route->expressions().size() == 2 && sorted->sort_order().size() == 2 &&
        route->expressions()[0]->semantic_equals(*routed_join->left_keys()[0]) &&
        route->expressions()[1]->semantic_equals(*routed_join->left_keys()[1]) &&
        sorted->sort_order()[0]->child()->semantic_equals(*routed_join->left_keys()[0]) &&
        sorted->sort_order()[1]->child()->semantic_equals(*routed_join->left_keys()[1]),
        "Shuffle, Sort and Join must consume the same computed slot");
    check(e::exchange::ValidateRequirements::validate(*prepared) &&
        e::prepare_native_shuffle_join_keys(prepared) == prepared,
        "computed key preparation must preserve requirements and be idempotent");
}
void nested_existence_join_requirements() {
    const auto left_key = key("left_key"), alternate_key = key("alternate_key");
    const auto inner_key = key("inner_key"), outer_key = key("outer_key");
    for (const bool anti : {false, true}) {
        c::JoinType::Ptr inner_type = anti ? c::JoinType::Ptr(make<c::LeftAnti>()) : make<c::LeftSemi>();
        const auto inner = make<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{left_key},
            e::SparkPlan::Expressions{inner_key}, inner_type, std::nullopt,
            input({left_key, alternate_key}), input({inner_key}));
        auto outer_input = input({outer_key});
        for (const auto &demand : {left_key, alternate_key}) {
            const auto outer = make<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{demand},
                e::SparkPlan::Expressions{outer_key}, make<c::Inner>(), std::nullopt, inner, outer_input);
            const auto prepared = cast<e::joins::SortMergeJoinExec>(prepare(outer));
            const auto left_sort = cast<e::SortExec>(prepared->left());
            const auto right_sort = cast<e::SortExec>(prepared->right());
            check(left_sort && !left_sort->global() && right_sort && !right_sort->global(),
                "nested join must retain local ordering on both inputs");
            const auto left_exchange = cast<e::exchange::ShuffleExchangeExec>(left_sort->child());
            const auto right_exchange = cast<e::exchange::ShuffleExchangeExec>(right_sort->child());
            check(left_exchange && right_exchange && cast<e::joins::SortMergeJoinExec>(left_exchange->child()) &&
                right_exchange->child()->fast_equals(*outer_input),
                "materialize only the missing route; keep the peer's direct shuffle");
            const auto hash = cast<c::HashPartitioning>(left_exchange->output_partitioning());
            check(hash && hash->expressions().size() == 1 && hash->expressions()[0]->semantic_equals(*demand) &&
                hash->num_partitions() == right_exchange->output_partitioning()->num_partitions() &&
                e::exchange::ValidateRequirements::validate(*prepared),
                "materialized route must satisfy the actual join key and paired bucket domain");
        }
    }
}
void semi_join_exchange_reuse() {
    const auto left_key = key("left_key"), right_key = key("right_key");
    const auto shared_input = input({right_key});
    const auto semi_join = [&](const PP &right) {
        return make<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{left_key},
            e::SparkPlan::Expressions{right_key}, make<c::LeftSemi>(), std::nullopt,
            input({left_key}), right);
    };
    const auto plan = make<e::UnionExec>(e::SparkPlan::Children{
        semi_join(shared_input), semi_join(shared_input), semi_join(input({right_key, key("extra")}))});
    const auto right_sort = [](const PP &root, size_t branch) {
        return cast<e::SortExec>(cast<e::joins::SortMergeJoinExec>(root->children()[branch])->right());
    };

    e::NativeBatchPreparationOptions options;
    options.exchange_reuse = false;
    const auto separate = prepare(plan, options);
    const auto first = right_sort(separate, 0)->child();
    const auto second = right_sort(separate, 1)->child();
    check(first != second && first->canonicalized()->fast_equals(*second->canonicalized()),
        "reuse disabled retains two independently planned equivalent shuffles");

    options.exchange_reuse = true;
    const auto shared = prepare(plan, options);
    const auto producer = right_sort(shared, 0)->child();
    const auto consumer = right_sort(shared, 1);
    const auto occurrence = cast<e::ProjectExec>(consumer->child());
    check(bool(occurrence), "equivalent semi join gets its own shuffle reader projection");
    check(occurrence->child() == producer, "semi join reader uses the first shuffle producer");
    check(occurrence->output().size() == 1 &&
        occurrence->output()[0]->fast_equals(*second->output()[0]),
        "semi join reader preserves the original consumer attribute");
    check(bool(cast<e::exchange::ShuffleExchangeExec>(right_sort(shared, 2)->child())) &&
        e::exchange::ValidateRequirements::validate(*shared),
        "distinct right input keeps its own shuffle and all sorts remain valid");
}
void capability_failures() {
    auto k = key("k"); auto scan = input({k});
    auto range = make<c::Range>(0, 10, 1, 2);
    auto batch_range = make<e::RangeExec>(range);
    check(prepare(batch_range) == batch_range, "ordinary Range remains in the native batch preparation domain");
    auto stream_range = make<e::RangeExec>(make<c::Range>(
        0, 10, 1, 2, range->output(), true));
    rejects([&] { prepare(stream_range); }, "streaming Range");
    rejects([&] { prepare(make<e::PlanLater>(scan->logical_link())); }, "PlanLater");
    rejects([&] { prepare(make<UnknownUnary>(scan)); }, "no installed preparation contract");
    auto scalar = make<c::ScalarSubquery>(scan->logical_link());
    auto project = make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(scalar, "scalar")}, scan);
    rejects([&] { prepare(project); }, "subquery preparation");
    // Only the source-lowered ordinary scalar descriptor is admitted. This
    // is a structural preparation assertion, not a completed execution claim.
    auto access=c::CurrentAccess::get();
    auto collected=e::SubqueryExec::create_for_scalar_subquery(access,"native-scalar",scan);
    auto executable=make<e::ScalarSubquery>(collected,c::ExprId::new_expr_id());
    auto bound_scalar=make<e::ProjectExec>(e::ProjectExec::NamedList{make<c::Alias>(executable,"scalar")},scan);
    check(bool(prepare(bound_scalar)),"ordinary bounded scalar preparation remains distinct from logical/foreign plans");
    auto unbounded=make<e::SubqueryExec>("unbounded",scan);
    auto wrong_scalar=make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(make<e::ScalarSubquery>(unbounded,c::ExprId::new_expr_id()),"scalar")},scan);
    rejects([&] { prepare(wrong_scalar); },"bounded ordinary");
    auto physical = make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(make<PhysicalSubqueryExpression>(scan), "physical")}, scan);
    rejects([&] { prepare(physical); }, "subquery preparation");
    auto expression_inner = make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(make<HiddenExpression>(scalar), "hidden")}, scan);
    rejects([&] { prepare(expression_inner); }, "subquery preparation");
    auto python = make<e::ProjectExec>(e::ProjectExec::NamedList{
        make<c::Alias>(make<HiddenExpression>(c::AnyTreeNode::AnyPtr{}, true), "python")}, scan);
    rejects([&] { prepare(python); }, "JVM/Python object");
    // Hidden inner children do not appear in ordinary SparkPlan/Expression foreach.
    auto hidden = make<Input>(e::SparkPlan::Attributes{k}, scan->output_partitioning(),
        std::vector<c::AnyTreeNode::AnyPtr>{scalar});
    rejects([&] { prepare(hidden); }, "subquery preparation");
    auto hidden_plan = make<Input>(e::SparkPlan::Attributes{k}, scan->output_partitioning(),
        std::vector<c::AnyTreeNode::AnyPtr>{make<e::PlanLater>(scan->logical_link())});
    rejects([&] { prepare(hidden_plan); }, "PlanLater");
    auto streaming = make<e::aggregate::SortAggregateExec>(std::nullopt, true, 2,
        e::aggregate::SortAggregateExec::NamedList{k}, e::aggregate::SortAggregateExec::AggregateList{},
        e::SparkPlan::Attributes{}, 0, e::aggregate::SortAggregateExec::NamedList{k}, scan);
    rejects([&] { prepare(streaming); }, "streaming aggregate");
    for (int requested = 0; requested < 3; ++requested) {
        e::NativeBatchPreparationOptions options;
        if (requested == 0) options.adaptive_execution = true;
        if (requested == 1) options.exchange_reuse = true;
        if (requested == 2) options.subquery_reuse = true;
        if (requested == 1 || requested == 2) {
            check(!e::build_native_batch_preparations(options).empty(),"optional reuse retains the complete preparation chain");
            e::validate_native_batch_preparation_input(scan,options);
            continue;
        }
        rejects([&] { e::build_native_batch_preparations(options); }, "not installed");
        rejects([&] { e::validate_native_batch_preparation_input(scan, options); }, "not installed");
    }
    e::NativeBatchPreparationOptions invalid;
    invalid.requirements.num_shuffle_partitions = 0;
    rejects([&] { e::build_native_batch_preparations(invalid); }, "positive");
    rejects([&] { e::validate_native_batch_preparation_input({}); }, "requires a physical plan");
}
}

TEST(SparkNativePreparations, SourceOrderAndRequiredPreparation) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        source_order_and_required_preparation();
    });
}

TEST(SparkNativePreparations, JoinAndLimitRequirements) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        join_and_limit_requirements();
    });
}

TEST(SparkNativePreparations, ComputedJoinKeyAtShuffle) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        computed_join_key_at_shuffle();
    });
}

TEST(SparkNativePreparations, NestedExistenceJoinRequirements) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        nested_existence_join_requirements();
    });
}

TEST(SparkNativePreparations, SemiJoinExchangeReuse) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        semi_join_exchange_reuse();
    });
}

TEST(SparkNativePreparations, BoundedScalarReuse) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        auto access = c::CurrentAccess::get();
        auto scalar = [&](int64_t start, const std::string &name, bool limited = false) {
            auto source = make<e::RangeExec>(make<c::Range>(start, start + 1, 1, 1));
            PP child = source;
            if (limited) child = make<e::LocalLimitExec>(1, source);
            auto exec = e::SubqueryExec::create_for_scalar_subquery(access, name, child);
            return make<c::Alias>(make<e::ScalarSubquery>(exec, c::ExprId::new_expr_id()), name);
        };
        auto signed_zero = [&](double value, const std::string &name) {
            auto range = make<e::RangeExec>(make<c::Range>(0, 1, 1, 1));
            auto projection = make<e::ProjectExec>(e::ProjectExec::NamedList{
                make<c::Alias>(make<c::Literal>(duckdb::Value::DOUBLE(value)), "v")}, range);
            auto exec = e::SubqueryExec::create_for_scalar_subquery(access, name, projection);
            return make<c::Alias>(make<e::ScalarSubquery>(exec, c::ExprId::new_expr_id()), name);
        };
        auto plan = make<e::ProjectExec>(e::ProjectExec::NamedList{
            scalar(7, "a"), scalar(7, "b"), scalar(8, "c"),
            scalar(7, "d", true), scalar(7, "e", true),
            signed_zero(0.0, "f"), signed_zero(-0.0, "g")}, input({key("k")}));
        for (const bool enabled : {false, true}) {
            e::NativeBatchPreparationOptions options;
            options.subquery_reuse = enabled;
            const auto project = cast<e::ProjectExec>(prepare(plan, options));
            const auto columns = project->project_list();
            auto subquery = [&](size_t i) {
                return cast<e::ScalarSubquery>(cast<c::Alias>(columns[i])->child())->plan();
            };
            const auto reused = cast<e::ReusedSubqueryExec>(subquery(1));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(0)));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(2)));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(3)));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(4)));
            EXPECT_NE(subquery(3), subquery(4));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(5)));
            ASSERT_TRUE(cast<e::SubqueryExec>(subquery(6)));
            EXPECT_TRUE(subquery(5)->same_result(*subquery(6)));
            EXPECT_NE(subquery(5), subquery(6));
            ASSERT_EQ(bool(reused), enabled);
            if (enabled) EXPECT_EQ(reused->child(), subquery(0));
            else EXPECT_NE(subquery(0), subquery(1));
        }
    });
}

TEST(SparkNativePreparations, CapabilityFailures) {
    lemo::test::physical::owner_run([] {
        lemo::test::initialize_planner_conf();
        capability_failures();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
