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
#include "lemo/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp"
#include "lemo/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/analysis/unresolved_pipe_aggregate_ordinal.hpp"
#include "lemo/catalyst/analysis/unresolved_alias.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <limits>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(args))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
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
    Ptr copy_with_children(Children children)const override{return make_node<Function>(std::move(children));}
private:PlanningFields<StoredChildren> fields_;
};
class SHint final:public SortHint{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<SHint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:SHint(PlanningOwnerAccess &access,GCArgs &&)noexcept:SortHint(access){}
};
class AHint final:public AggregateHint{
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<AHint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:AHint(PlanningOwnerAccess &access,GCArgs &&)noexcept:AggregateHint(access){}
};
auto integer(int32_t value) { return make_node<Literal>(duckdb::Value::INTEGER(value)); }
auto ordinal(int32_t value, int64_t line = 2) {
    Origin origin; origin.line = line;
    return CurrentOrigin::with_origin(origin, [&] { return make_node<UnresolvedOrdinal>(value); });
}
auto alias(Expression::Ptr value) { return make_node<Alias>(std::move(value), "selected"); }
struct Fixture {
    PlanningBorrow<const ResolveOrdinalInOrderByAndGroupBy> rule=make_node<ResolveOrdinalInOrderByAndGroupBy>();
    PlanningBorrow<const AttributeReference> a = make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    PlanningBorrow<const AttributeReference> b = make_node<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    PlanningBorrow<const LocalRelation> data = make_node<LocalRelation>(LogicalPlan::Attributes{a, b});
};
template<class F> void error(F action, const std::string &condition, const std::string &state,
                           int64_t line, int32_t index, const std::string &extra_key, const std::string &extra_value) {
    try { action(); } catch (const AnalysisException &e) {
        check(e.condition == condition && e.sql_state == state && e.origin.line == line &&
            e.parameters.at("index") == std::to_string(index) && e.parameters.at(extra_key) == extra_value,
            "source error condition/state/parameters/Origin");
        return;
    }
    throw std::runtime_error("expected AnalysisException");
}
void sort_contract() {
    Fixture f;
    auto hint = make_node<SHint>();
    Origin origin; origin.line = 9;
    auto first = CurrentOrigin::with_origin(origin, [&] {
        return make_node<SortOrder>(ordinal(2), SortDirection::descending(), NullOrdering::nulls_first(),
            Expression::Children{f.a}, NativeOrderingBinding{duckdb::LogicalType::INTEGER, duckdb::LogicalType::INTEGER});
    });
    auto untouched = make_node<SortOrder>(f.a, SortDirection::ascending());
    auto input = make_node<Sort>(SortOrder::Ordering{first, untouched}, true, f.data, hint);
    const TreeNodeTag<int> tag{"ordinal_fixture"}; input->set_tag_value(tag, 8);
    auto result = CurrentAccess::get().cast<const Sort>(f.rule->apply(input));
    check(result && result->order().at(0)->child() == f.b && result->order().at(1) == untouched && result->global() &&
        result->hint() == hint && result->child() == f.data && result->get_tag_value(tag) == 8, "sort target and fields");
    check(result->order().at(0)->direction() == first->direction() && result->order().at(0)->null_ordering() == first->null_ordering() &&
        result->order().at(0)->same_order_expressions().empty() && !result->order().at(0)->native_binding() && !result->order().at(0)->resolved(),
        "new sort key needs native ordering proof and clears old same-order expressions");
    check(f.rule->apply(result) == result && !result->analyzed(), "stable rewrite does not mark analyzed");
    for (int32_t index : {0, -1, 3, std::numeric_limits<int32_t>::min(), std::numeric_limits<int32_t>::max()}) {
        auto order = CurrentOrigin::with_origin(origin, [&] { return make_node<SortOrder>(ordinal(index, 3), SortDirection::ascending()); });
        error([&] { f.rule->apply(make_node<Sort>(SortOrder::Ordering{order}, false, f.data)); },
            "ORDER_BY_POS_OUT_OF_RANGE", "42805", 9, index, "size", "2");
    }
    auto nested = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(
        make_node<Add>(ordinal(1), integer(1)), SortDirection::ascending())}, false, f.data);
    check(f.rule->apply(nested) == nested, "nested ordinal is not direct SortOrder child");
    auto unresolved_child = make_node<Project>(Project::ProjectList{alias(make_node<UnresolvedAttribute>(std::vector<std::string>{"pending"}))}, f.data);
    auto waiting = make_node<Sort>(SortOrder::Ordering{first}, false, unresolved_child);
    check(f.rule->apply(waiting) == waiting, "unresolved child prevents ordinal interpretation");
    input->set_analyzed(); check(f.rule->apply(input) == input, "analyzed protection");
    auto literals = make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(integer(1), SortDirection::ascending())}, false, f.data);
    auto bound = CurrentAccess::get().cast<const Sort>(f.rule->apply(make_node<SubstituteUnresolvedOrdinals>()->apply(literals)));
    check(bound->order().at(0)->child() == f.a, "real substitution marker consumed by Resolution rule");
}
void group_contract() {
    Fixture f;
    auto selected = alias(f.b);
    auto hint = make_node<AHint>();
    auto input = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1)}, Aggregate::AggregateList{selected}, f.data, hint);
    auto result = CurrentAccess::get().cast<const Aggregate>(f.rule->apply(input));
    check(result && result->grouping_expressions().at(0) == selected && result->aggregate_expressions().at(0) == selected &&
        result->child() == f.data && result->hint() == hint, "ordinary group ordinal preserves original Alias and plan fields");
    auto literal_input = make_node<Aggregate>(LogicalPlan::Expressions{integer(1)}, Aggregate::AggregateList{alias(integer(100))}, f.data);
    auto substitute=make_node<SubstituteUnresolvedOrdinals>();
    auto pass = [&](LogicalPlan::Ptr plan) { return CurrentAccess::get().cast<const Aggregate>(f.rule->apply(substitute->apply(plan))); };
    auto once = pass(literal_input); auto twice = pass(once);
    check(IntegerLiteral::unapply(*once->grouping_expressions().at(0)) == 1 && IntegerLiteral::unapply(*twice->grouping_expressions().at(0)) == 1,
        "SPARK-45920 retains grouping position rather than selected integer on repeated analysis");
    for (auto value : {duckdb::Value::BIGINT(100), duckdb::Value(duckdb::LogicalType::INTEGER)}) {
        auto item = alias(make_node<Literal>(value));
        auto plan = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1)}, Aggregate::AggregateList{item}, f.data);
        auto out = CurrentAccess::get().cast<const Aggregate>(f.rule->apply(plan));
        check(out->grouping_expressions().at(0) == item, "BIGINT and typed NULL do not trigger INTEGER stability substitution");
    }
    for (int32_t index : {0, -1, 2}) {
        auto plan = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(index, 15)}, Aggregate::AggregateList{selected}, f.data);
        error([&] { f.rule->apply(plan); }, "GROUP_BY_POS_OUT_OF_RANGE", "42805", 15, index, "size", "1");
    }
    auto ae = make_node<AggregateExpression>(make_node<Function>(Expression::Children{f.a}), AggregateMode::Complete, false);
    auto aggregate_select = alias(ae);
    auto invalid = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1, 16)}, Aggregate::AggregateList{aggregate_select}, f.data);
    error([&] { f.rule->apply(invalid); }, "GROUP_BY_POS_AGGREGATE", "42903", 16, 1, "aggExpr", aggregate_select->sql());
    auto unresolved = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1)},
        Aggregate::AggregateList{alias(make_node<UnresolvedAttribute>(std::vector<std::string>{"pending"}))}, f.data);
    check(f.rule->apply(unresolved) == unresolved, "unresolved select must wait");
    auto nested = make_node<Aggregate>(LogicalPlan::Expressions{make_node<Add>(ordinal(1), integer(2))}, Aggregate::AggregateList{selected}, f.data);
    check(f.rule->apply(nested) == nested, "ordinary expression descendants are not grouping-set recursion");
}
void pipe_contract() {
    Fixture f;
    auto marker = make_node<UnresolvedPipeAggregateOrdinal>(2);
    check(!marker->resolved() && !marker->foldable() && !marker->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_ORDINAL),
        "pipe marker is a separate unresolved leaf, without ordinary ordinal pattern");
    auto selected = make_node<UnresolvedAlias>(marker);
    auto input = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1)}, Aggregate::AggregateList{selected}, f.data);
    auto result = CurrentAccess::get().cast<const Aggregate>(f.rule->apply(input));
    check(result->aggregate_expressions().at(0) == f.b && result->grouping_expressions().at(0) == f.b,
        "pipe select marker refers to child output before GROUP BY ordinal refers to select");
    auto alone = make_node<Aggregate>(LogicalPlan::Expressions{}, Aggregate::AggregateList{selected}, f.data);
    check(f.rule->apply(alone) == alone, "pipe marker alone does not trigger source ordinary-ordinal pruning");
    for (int32_t index : {0, -1, 3, std::numeric_limits<int32_t>::min()}) {
        auto bad = make_node<Aggregate>(LogicalPlan::Expressions{ordinal(1)}, Aggregate::AggregateList{
            make_node<UnresolvedAlias>(make_node<UnresolvedPipeAggregateOrdinal>(index))}, f.data);
        try { f.rule->apply(bad); } catch (const std::out_of_range &) { continue; }
        throw std::runtime_error("invalid pipe marker was accepted");
    }
}
} // namespace

TEST(CatalystResolveOrdinals, SortContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { sort_contract(); });
}

TEST(CatalystResolveOrdinals, GroupContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { group_contract(); });
}

TEST(CatalystResolveOrdinals, PipeContract) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { pipe_contract(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
