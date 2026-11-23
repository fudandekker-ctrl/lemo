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
#include "cspark/catalyst/analysis/global_aggregates.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
public:
    explicit Function(Children args):children_(std::move(args)){}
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
    Ptr copy_with_children(Children children)const override{return std::make_shared<Function>(std::move(children));}
private:const Children children_;
};

auto alias(Expression::Ptr child, const std::string &name) {
    return std::make_shared<Alias>(std::move(child), name);
}
auto aggregate(Expression::Ptr child, ExprId id = ExprId::new_expr_id()) {
    return std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{std::move(child)}),
        AggregateMode::Complete, false, std::nullopt, id);
}
auto window(Expression::Ptr child) {
    auto spec = std::make_shared<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{},
        std::make_shared<UnspecifiedFrame>());
    return std::make_shared<WindowExpression>(std::move(child), std::move(spec));
}
void ordinary_and_unresolved() {
    GlobalAggregates rule;
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto plain = std::make_shared<Project>(Project::ProjectList{a}, data);
    check(rule.apply(plain) == plain && !GlobalAggregates::contains_aggregates({a}), "plain Project is unchanged");
    auto selected = alias(aggregate(a), "total");
    Origin origin; origin.line = 17;
    auto project = CurrentOrigin::with_origin(origin, [&] {
        return std::make_shared<Project>(Project::ProjectList{selected}, data);
    });
    const TreeNodeTag<int> tag{"global_aggregates_fixture"};
    project->set_tag_value(tag, 12);
    auto result = std::dynamic_pointer_cast<const Aggregate>(rule.apply(project));
    check(result && result->grouping_expressions().empty() && result->aggregate_expressions()[0] == selected &&
        result->child() == data, "global Aggregate retains exact select and child");
    check(rule.apply(result) == result && !result->analyzed(), "rewrite is stable and does not mark analysis complete");
    check(result->origin().line == origin.line && result->get_tag_value(tag) == 12,
        "source traversal transfers origin and tags");
    auto pending = aggregate(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"}));
    auto unresolved = std::make_shared<Project>(Project::ProjectList{alias(pending, "pending_sum")}, data);
    check(!pending->resolved() && std::dynamic_pointer_cast<const Aggregate>(rule.apply(unresolved)),
        "classification does not wait for aggregate arguments to resolve");
    auto outer = std::make_shared<Project>(Project::ProjectList{selected->to_attribute()}, project);
    auto outer_result = std::dynamic_pointer_cast<const Project>(rule.apply(outer));
    check(outer_result && std::dynamic_pointer_cast<const Aggregate>(outer_result->child()) &&
        outer_result->project_list()[0] == outer->project_list()[0], "operator traversal rewrites nested Project child");
    auto analyzed = std::make_shared<Project>(Project::ProjectList{selected}, data);
    analyzed->set_analyzed();
    check(rule.apply(analyzed) == analyzed, "already analyzed plans are skipped");
    check(result->output()[0]->expr_id() == selected->expr_id() && !result->hint(), "output identity and empty aggregate hint");

}
void windows_and_structural_identity() {
    GlobalAggregates rule;
    auto a = std::make_shared<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto data = std::make_shared<LocalRelation>(LogicalPlan::Attributes{a});
    auto ae = aggregate(a);
    auto resolved_window = window(ae);
    auto unresolved_window = std::make_shared<UnresolvedWindowExpression>(ae, WindowSpecReference{"w"});
    auto project = std::make_shared<Project>(Project::ProjectList{a, alias(resolved_window, "w")}, data);
    auto pending = std::make_shared<Project>(Project::ProjectList{alias(unresolved_window, "w")}, data);
    check(rule.apply(project) == project && rule.apply(pending) == pending,
        "resolved and unresolved window-only aggregates do not collapse input rows");
    auto other = aggregate(a);
    check(ae->semantic_equals(*other) && !ae->fast_equals(*other), "fixture distinguishes structural and semantic identity");
    check(GlobalAggregates::contains_aggregates({resolved_window, other}) &&
          GlobalAggregates::contains_aggregates({unresolved_window, other}),
        "semantic-equivalent ordinary aggregate with different resultId remains global");
    auto equal_copy = aggregate(a, ae->result_id());
    check(ae != equal_copy && ae->fast_equals(*equal_copy), "fixture has separate structurally equal aggregate");
    check(!GlobalAggregates::contains_aggregates({resolved_window, equal_copy}) &&
          !GlobalAggregates::contains_aggregates({unresolved_window, equal_copy}),
        "source Set uses structural equality across entire select, not pointer or semantic equality");
    auto nested = window(aggregate(ae));
    check(GlobalAggregates::contains_aggregates({nested}), "inner aggregate under window aggregate remains global");
    auto nested_project = std::make_shared<Project>(Project::ProjectList{alias(nested, "nested")}, data);
    check(std::dynamic_pointer_cast<const Aggregate>(rule.apply(nested_project)) != nullptr,
        "nested window aggregate promotes Project without asking for aggregate state");
    check(!GlobalAggregates::contains_aggregates({}), "empty expression sequence has no aggregate");
}
} // namespace
int main() {
    try { ordinary_and_unresolved(); windows_and_structural_identity(); }
    catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
