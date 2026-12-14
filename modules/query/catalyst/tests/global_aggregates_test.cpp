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
#include "lemo/catalyst/analysis/global_aggregates.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto as(PlanningBorrow<U> value){auto access=CurrentAccess::get();return access.cast<const T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
private:
    using Stored=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<Stored> fields;};
    friend struct NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){
        return {capture_origin(),{FieldCodec<Children>::store(access,std::move(args))}};
    }
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept
        :AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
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
    Ptr copy_with_children(Children children)const override{return make<Function>(std::move(children));}
private:PlanningFields<Stored> fields_;
};

auto alias(Expression::Ptr child, const std::string &name) {
    return make<Alias>(std::move(child), name);
}
auto aggregate(Expression::Ptr child, ExprId id = ExprId::new_expr_id()) {
    return make<AggregateExpression>(make<Function>(Expression::Children{std::move(child)}),
        AggregateMode::Complete, false, std::nullopt, id);
}
auto window(Expression::Ptr child) {
    auto spec = make<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{},
        make<UnspecifiedFrame>());
    return make<WindowExpression>(std::move(child), std::move(spec));
}
void ordinary_and_unresolved() {
    auto rule=make<GlobalAggregates>();
    auto a = make<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto data = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto plain = make<Project>(Project::ProjectList{a}, data);
    check(rule->apply(plain) == plain && !GlobalAggregates::contains_aggregates({a}), "plain Project is unchanged");
    auto selected = alias(aggregate(a), "total");
    Origin origin; origin.line = 17;
    auto project = CurrentOrigin::with_origin(origin, [&] {
        return make<Project>(Project::ProjectList{selected}, data);
    });
    const TreeNodeTag<int> tag{"global_aggregates_fixture"};
    project->set_tag_value(tag, 12);
    auto result = as<Aggregate>(rule->apply(project));
    check(result && result->grouping_expressions().empty() && result->aggregate_expressions().at(0) == selected &&
        result->child() == data, "global Aggregate retains exact select and child");
    check(rule->apply(result) == result && !result->analyzed(), "rewrite is stable and does not mark analysis complete");
    check(result->origin().line == origin.line && result->get_tag_value(tag) == 12,
        "source traversal transfers origin and tags");
    auto pending = aggregate(make<UnresolvedAttribute>(std::vector<std::string>{"pending"}));
    auto unresolved = make<Project>(Project::ProjectList{alias(pending, "pending_sum")}, data);
    check(!pending->resolved() && as<Aggregate>(rule->apply(unresolved)),
        "classification does not wait for aggregate arguments to resolve");
    auto outer = make<Project>(Project::ProjectList{selected->to_attribute()}, project);
    auto outer_result = as<Project>(rule->apply(outer));
    check(outer_result && as<Aggregate>(outer_result->child()) &&
        outer_result->project_list()[0] == outer->project_list()[0], "operator traversal rewrites nested Project child");
    auto analyzed = make<Project>(Project::ProjectList{selected}, data);
    analyzed->set_analyzed();
    check(rule->apply(analyzed) == analyzed, "already analyzed plans are skipped");
    check(result->output().at(0)->expr_id() == selected->expr_id() && !result->hint(), "output identity and empty aggregate hint");

}
void windows_and_structural_identity() {
    auto rule=make<GlobalAggregates>();
    auto a = make<AttributeReference>("a", duckdb::LogicalType::BOOLEAN);
    auto data = make<LocalRelation>(LogicalPlan::Attributes{a});
    auto ae = aggregate(a);
    auto resolved_window = window(ae);
    auto unresolved_window = make<UnresolvedWindowExpression>(ae, WindowSpecReference{"w"});
    auto project = make<Project>(Project::ProjectList{a, alias(resolved_window, "w")}, data);
    auto pending = make<Project>(Project::ProjectList{alias(unresolved_window, "w")}, data);
    check(rule->apply(project) == project && rule->apply(pending) == pending,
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
    auto nested_project = make<Project>(Project::ProjectList{alias(nested, "nested")}, data);
    check(as<Aggregate>(rule->apply(nested_project)) != nullptr,
        "nested window aggregate promotes Project without asking for aggregate state");
    check(!GlobalAggregates::contains_aggregates({}), "empty expression sequence has no aggregate");
}
} // namespace

TEST(CatalystGlobalAggregates, OrdinaryAndUnresolved) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinary_and_unresolved(); });
    host.close();
}

TEST(CatalystGlobalAggregates, WindowsAndStructuralIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { windows_and_structural_identity(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
