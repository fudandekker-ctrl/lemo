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
#include "cspark/execution/native_preparations.hpp"
#include "cspark/execution/range_exec.hpp"
#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/spark_strategies.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/limit.hpp"
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/joins/sort_merge_join_exec.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace e = cspark::execution;
namespace d = duckdb;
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
public:
    explicit Input(Attributes output,
        c::PartitioningPtr partitioning = std::make_shared<c::UnknownPartitioning>(4),
        std::vector<c::AnyTreeNode::AnyPtr> hidden = {})
        : output_(std::move(output)), partitioning_(std::move(partitioning)), hidden_(std::move(hidden)) {}
    Attributes output() const override { return output_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    std::vector<c::AnyTreeNode::AnyPtr> inner_children() const override { return hidden_; }
    std::string node_name() const override { return "NativePreparationInputFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "input is leaf");
        return std::make_shared<Input>(output_, partitioning_, hidden_);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "input expression fields"); return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        const auto &input = static_cast<const Input &>(other);
        return output_ == input.output_ && partitioning_ == input.partitioning_ && hidden_ == input.hidden_;
    }
    size_t parameter_hash() const override { return output_.size(); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("metadata input has no Task backend"); }
private:
    const Attributes output_;
    const c::PartitioningPtr partitioning_;
    const std::vector<c::AnyTreeNode::AnyPtr> hidden_;
};
class UnknownUnary final : public e::UnaryExecNode {
public:
    explicit UnknownUnary(PP child) : UnaryExecNode(std::move(child)) {}
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "UnknownJvmOperatorFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<UnknownUnary>(children.at(0)); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        check(expressions.empty(), "unknown expression fields"); return copy_with_children(children());
    }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    BatchRDDPtr do_execute() const override { throw std::logic_error("unknown node cannot execute"); }
};
class HiddenExpression final : public c::LeafLike<c::Expression> {
public:
    explicit HiddenExpression(c::AnyTreeNode::AnyPtr hidden = {}, bool python = false)
        : LeafLike(Children{}), hidden_(std::move(hidden)), python_(python) {}
    std::vector<c::AnyTreeNode::AnyPtr> inner_children() const override {
        return hidden_ ? std::vector<c::AnyTreeNode::AnyPtr>{hidden_} : std::vector<c::AnyTreeNode::AnyPtr>{};
    }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "HiddenPreparationExpressionFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "hidden expression is leaf"); return std::make_shared<HiddenExpression>(hidden_, python_);
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &expression = static_cast<const HiddenExpression &>(other);
        return hidden_ == expression.hidden_ && python_ == expression.python_;
    }
    size_t parameter_hash() const override { return python_; }
    std::vector<c::TreePattern> node_patterns() const override {
        return python_ ? std::vector<c::TreePattern>{c::TreePattern::PYTHON_UDF} : std::vector<c::TreePattern>{};
    }
private:
    const c::AnyTreeNode::AnyPtr hidden_;
    const bool python_;
};
class PhysicalSubqueryExpression final : public c::LeafLike<c::PlanExpression<e::SparkPlan>> {
public:
    explicit PhysicalSubqueryExpression(PlanPtr plan, c::ExprId id = c::ExprId::new_expr_id())
        : LeafLike(Children{}), plan_(std::move(plan)), id_(id) {}
    const PlanPtr &plan() const override { return plan_; }
    c::ExprId expr_id() const override { return id_; }
    std::shared_ptr<const c::PlanExpression<e::SparkPlan>> with_new_plan(PlanPtr plan) const override {
        return std::make_shared<PhysicalSubqueryExpression>(std::move(plan), id_);
    }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "PhysicalSubqueryPreparationFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children children) const override {
        check(children.empty(), "physical subquery expression is leaf");
        return std::make_shared<PhysicalSubqueryExpression>(plan_, id_);
    }
    bool same_parameters(const c::Expression &other) const override {
        const auto &expression = static_cast<const PhysicalSubqueryExpression &>(other);
        return plan_ == expression.plan_ && id_ == expression.id_;
    }
    size_t parameter_hash() const override { return id_.hash_code(); }
private:
    const PlanPtr plan_;
    const c::ExprId id_;
};
auto key(const char *name) { return std::make_shared<c::AttributeReference>(name, d::LogicalType::INTEGER); }
auto order(const c::Expression::Ptr &key) {
    return std::make_shared<c::SortOrder>(key, c::SortDirection::ascending());
}
auto input(const e::SparkPlan::Attributes &attributes) {
    auto result = std::make_shared<Input>(attributes);
    result->set_logical_link(std::make_shared<c::LocalRelation>(attributes));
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
    auto sort = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order(k)}, true, scan);
    rejects([&] { e::validate_native_batch_preparation_output(sort, options); }, "unmet distribution");
    const auto prepared = std::dynamic_pointer_cast<const e::SortExec>(prepare(sort, options));
    const auto exchange = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(prepared->child());
    check(exchange && dynamic_cast<const c::RangePartitioning *>(exchange->output_partitioning().get()) &&
        exchange->output_partitioning()->num_partitions() == 7,
        "disabled optional optimizations retain mandatory global range distribution");
    check(e::exchange::ValidateRequirements::validate(*prepared), "prepared global order satisfies physical requirements");
}
void join_and_limit_requirements() {
    auto l = key("l"), r = key("r");
    auto left = input({l}), right = input({r});
    auto join = std::make_shared<e::joins::SortMergeJoinExec>(e::SparkPlan::Expressions{l},
        e::SparkPlan::Expressions{r}, std::make_shared<c::Inner>(), std::nullopt, left, right);
    e::NativeBatchPreparationOptions options;
    options.requirements.num_shuffle_partitions = 6;
    options.requirements.default_num_shuffle_partitions = 6;
    const auto prepared = prepare(join, options);
    for (const auto &child : prepared->children()) {
        const auto sort = std::dynamic_pointer_cast<const e::SortExec>(child);
        check(sort && !sort->global(), "join preparation installs required local sorting");
        const auto shuffle = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(sort->child());
        check(shuffle && shuffle->output_partitioning()->num_partitions() == 6,
            "join requirements install compatible six-way shuffle inputs");
    }
    auto sorted = std::make_shared<e::SortExec>(c::SortOrder::Ordering{order(l)}, true, left);
    sorted->set_logical_link(std::make_shared<c::Sort>(c::SortOrder::Ordering{order(l)}, true, left->logical_link()));
    auto limit = std::make_shared<e::GlobalLimitExec>(5, sorted, 1);
    const auto limited = std::dynamic_pointer_cast<const e::GlobalLimitExec>(prepare(limit, options));
    const auto restored = std::dynamic_pointer_cast<const e::SortExec>(limited->child());
    check(restored && !restored->global(), "limit ordering compensation runs after required Single shuffle");
    const auto gathered = std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(restored->child());
    check(gathered && dynamic_cast<const c::SinglePartition *>(gathered->output_partitioning().get()),
        "global limit retains its necessary Single input contract");
}
void capability_failures() {
    auto k = key("k"); auto scan = input({k});
    auto range = std::make_shared<c::Range>(0, 10, 1, 2);
    auto batch_range = std::make_shared<e::RangeExec>(range);
    check(prepare(batch_range) == batch_range, "ordinary Range remains in the native batch preparation domain");
    auto stream_range = std::make_shared<e::RangeExec>(std::make_shared<c::Range>(
        0, 10, 1, 2, range->output(), true));
    rejects([&] { prepare(stream_range); }, "streaming Range");
    rejects([&] { prepare(std::make_shared<e::PlanLater>(scan->logical_link())); }, "PlanLater");
    rejects([&] { prepare(std::make_shared<UnknownUnary>(scan)); }, "no installed preparation contract");
    auto scalar = std::make_shared<c::ScalarSubquery>(scan->logical_link());
    auto project = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(scalar, "scalar")}, scan);
    rejects([&] { prepare(project); }, "subquery preparation");
    auto physical = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<PhysicalSubqueryExpression>(scan), "physical")}, scan);
    rejects([&] { prepare(physical); }, "subquery preparation");
    auto expression_inner = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<HiddenExpression>(scalar), "hidden")}, scan);
    rejects([&] { prepare(expression_inner); }, "subquery preparation");
    auto python = std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{
        std::make_shared<c::Alias>(std::make_shared<HiddenExpression>(c::AnyTreeNode::AnyPtr{}, true), "python")}, scan);
    rejects([&] { prepare(python); }, "JVM/Python object");
    // Hidden inner children do not appear in ordinary SparkPlan/Expression foreach.
    auto hidden = std::make_shared<Input>(e::SparkPlan::Attributes{k}, scan->output_partitioning(),
        std::vector<c::AnyTreeNode::AnyPtr>{scalar});
    rejects([&] { prepare(hidden); }, "subquery preparation");
    auto hidden_plan = std::make_shared<Input>(e::SparkPlan::Attributes{k}, scan->output_partitioning(),
        std::vector<c::AnyTreeNode::AnyPtr>{std::make_shared<e::PlanLater>(scan->logical_link())});
    rejects([&] { prepare(hidden_plan); }, "PlanLater");
    auto streaming = std::make_shared<e::aggregate::SortAggregateExec>(std::nullopt, true, 2,
        e::aggregate::SortAggregateExec::NamedList{k}, e::aggregate::SortAggregateExec::AggregateList{},
        e::SparkPlan::Attributes{}, 0, e::aggregate::SortAggregateExec::NamedList{k}, scan);
    rejects([&] { prepare(streaming); }, "streaming aggregate");
    for (int requested = 0; requested < 3; ++requested) {
        e::NativeBatchPreparationOptions options;
        if (requested == 0) options.adaptive_execution = true;
        if (requested == 1) options.exchange_reuse = true;
        if (requested == 2) options.subquery_reuse = true;
        rejects([&] { e::build_native_batch_preparations(options); }, "not installed");
        rejects([&] { e::validate_native_batch_preparation_input(scan, options); }, "not installed");
    }
    e::NativeBatchPreparationOptions invalid;
    invalid.requirements.num_shuffle_partitions = 0;
    rejects([&] { e::build_native_batch_preparations(invalid); }, "positive");
    rejects([&] { e::validate_native_batch_preparation_input({}); }, "requires a physical plan");
}
}
int main() {
    try {
        source_order_and_required_preparation();
        join_and_limit_requirements();
        capability_failures();
        std::cout << "native batch preparations passed\n";
        return 0;
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
