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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/resolver/resolution_validator.hpp"
#include "lemo/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "lemo/catalyst/extended_analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
namespace d=duckdb;
using Plan=LogicalPlan::Ptr;
using Names=Project::ProjectList;
void check(bool v,const char *m) { if (!v) throw std::runtime_error(m); }
auto attr(const char *name="a",d::LogicalType type=d::LogicalType::INTEGER) { return make<AttributeReference>(name,type); }
auto input(AttributePtr a) { return make<LocalRelation>(LogicalPlan::Attributes{a}); }
void valid(const Plan &p) { make<ResolutionValidator>()->validate_plan(p);check(!p->analyzed(),"validator does not mark analyzed"); }
void invalid(const Plan &p,const char *message) {
    try { make<ResolutionValidator>()->validate_plan(p); }
    catch (const ExtendedAnalysisException &e) {
        check(e.condition=="INTERNAL_ERROR" && CurrentAccess::get().borrow(e.plan())==p && std::string(e.what()).find(message)!=std::string::npos,"source error wrapper and original plan");
        bool has_cause=false;try { std::rethrow_if_nested(e); } catch (const std::exception &) { has_cause=true; }
        check(has_cause,"validation error retains original C++ cause");check(!p->analyzed(),"failed validation leaves analyzed false");return;
    }
    throw std::runtime_error(std::string("expected validation failure: ") + message + " for " + p->node_name());
}
void visibility() {
    auto a=attr(),b=attr("b");auto relation=input(a);
    valid(make<Project>(Names{a,a},relation));
    invalid(make<Project>(Names{b},relation),"missing from attribute scope");
    auto x=make<Alias>(a,"x");
    auto inner=make<Project>(Names{x},relation);
    valid(make<Project>(Names{x->to_attribute()},inner));
    invalid(make<Project>(Names{a},inner),"missing from attribute scope");
    auto boolean=attr("flag",d::LogicalType::BOOLEAN);
    valid(make<Filter>(boolean,input(boolean)));
    invalid(make<Filter>(a,relation),"must be boolean");
    invalid(make<Filter>(boolean,relation),"missing from attribute scope");
    valid(make<Filter>(make<IsNotNull>(a),relation));
    auto limit=make<Literal>(d::Value(1));
    valid(make<GlobalLimit>(limit,make<LocalLimit>(limit,make<Distinct>(make<SubqueryAlias>("t",relation)))));
    valid(make<Aggregate>(Expression::Children{a},Names{a},relation));
    invalid(make<Aggregate>(Expression::Children{},Names{b},relation),"missing from attribute scope");
    invalid(make<UnresolvedRelation>(std::vector<std::string>{"missing"}),"Unsupported operator");
    invalid(make<Join>(relation,input(b),JoinType::parse("inner")),"Unsupported operator");
}
void native_types() {
    d::DuckDB db(nullptr);d::Connection connection(db);
    auto a=attr();auto b=attr("b",d::LogicalType::BOOLEAN);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b}));
    auto raw=make<GreaterThan>(a,a);
    invalid(make<Filter>(raw,input(a)),"Input types");
    auto bound=compiler.bind_comparison(raw);
    valid(make<Filter>(bound,input(a)));
    auto broken=bound->with_new_children({a,b});
    invalid(make<Filter>(broken,make<LocalRelation>(LogicalPlan::Attributes{a,b})),"Input types");
}
void unions_and_cte() {
    auto a=attr(),b=attr("b");
    valid(make<Union>(LogicalPlan::Children{input(a),input(b)}));
    auto duplicated=make<LocalRelation>(LogicalPlan::Attributes{a,a});
    auto other=make<LocalRelation>(LogicalPlan::Attributes{b,b});
    valid(make<Union>(LogicalPlan::Children{duplicated,other}));
    invalid(make<Union>(LogicalPlan::Children{input(a),input(a)}),"Conflicting expression IDs");
    invalid(make<Union>(LogicalPlan::Children{input(a)}),"at least 2");
    invalid(make<Union>(LogicalPlan::Children{input(a),other}),"output length");
    invalid(make<Union>(LogicalPlan::Children{input(a),input(attr("text",d::LogicalType::VARCHAR))}),"Unexpected type");
    auto left=attr("left",d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}}));
    auto right=attr("right",d::LogicalType::STRUCT({{"y",d::LogicalType::INTEGER}}));
    valid(make<Union>(LogicalPlan::Children{input(left),input(right)}));
    auto different_structure = attr("different", d::LogicalType::STRUCT({{"y", d::LogicalType::VARCHAR}}));
    invalid(make<Union>(LogicalPlan::Children{input(left), input(different_structure)}), "Unexpected type");
    auto aligned=attr("right",left->data_type());
    valid(make<Union>(LogicalPlan::Children{input(left),input(aligned)}));
    auto definition=make<CTERelationDef>(input(a));
    auto reference=make<CTERelationRef>(definition->id(),true,LogicalPlan::Attributes{b},false);
    valid(make<WithCTE>(reference,WithCTE::Definitions{definition}));
    invalid(reference,"ref ID is not known");
    auto duplicate_def=make<CTERelationDef>(input(b),definition->id());
    invalid(make<WithCTE>(make<OneRowRelation>(),WithCTE::Definitions{definition,duplicate_def}),"Duplicate CTE relation def ID");
}
void scopes() {
    auto a=attr(),b=attr("b");auto stack=make<AttributeScopeStack>();
    stack->overwrite_top({a,a});check(stack->top().size()==1,"scope uses ExprId set semantics");
    bool propagated = false;
    try { stack->with_new_scope([&] { check(stack->top().empty(),"fresh scope starts empty");stack->overwrite_top({b});throw std::runtime_error("failure"); }); }
    catch (const std::runtime_error &error) { propagated = std::string(error.what())=="failure"; }
    check(propagated && stack->top().contains(*a) && !stack->top().contains(*b),"scope pop on exception restores outer attributes");
}
void mappings() {
    auto a=attr(),b=attr("b");auto assigner=make<ExpressionIdAssigner>();
    try { assigner->map_expression(a);throw std::runtime_error("missing mapping accepted"); } catch (const CatalystInternalError &) {}
    assigner->create_mapping({a});
    check(assigner->map_expression(a)->expr_id()==a->expr_id(),"seeded leftmost attribute retains ID");
    auto alias=make<Alias>(a,"x");TreeNodeTag<int> tag{"dataset_id"};alias->set_tag_value(tag,42);
    check(assigner->map_expression(alias)==alias,"leftmost Alias first encounter retains identity");
    auto second=assigner->map_expression(alias);
    check(second->expr_id()!=alias->expr_id() && second->get_tag_value(tag)==42,"repeated leftmost Alias gets new ID and tags");
    assigner->with_new_mapping([&] {
        check(!assigner->is_leftmost_branch(),"default child mapping is nonleftmost");assigner->create_mapping();
        auto mapped=assigner->map_expression(a);
        check(mapped->expr_id()!=a->expr_id() && assigner->map_expression(a)->expr_id()==mapped->expr_id(),"fresh branch remaps attributes consistently");
        auto x=assigner->map_expression(alias);auto y=assigner->map_expression(alias);
        check(x->expr_id()!=y->expr_id(),"nonleftmost Aliases regenerate on every encounter");
        try { assigner->create_mapping();throw std::runtime_error("mapping overwritten"); } catch (const CatalystInternalError &) {}
    });
    check(assigner->is_leftmost_branch() && assigner->map_expression(a)->expr_id()==a->expr_id(),"child scope restores parent mapping");
    bool propagated = false;
    try { assigner->with_new_mapping(true,[&] { check(assigner->is_leftmost_branch(),"nested leftmost propagation");throw std::runtime_error("expected"); }); } catch (const std::runtime_error &error) { propagated = std::string(error.what())=="expected"; }
    check(propagated && assigner->is_leftmost_branch(),"exception propagates and restores mapping stack");
    auto positional=make<ExpressionIdAssigner>();
    positional->create_mapping({b},LogicalPlan::Attributes{a});
    auto renamed=a->with_name("reference_name");
    check(positional->map_expression(renamed)->expr_id()==b->expr_id() && positional->map_expression(renamed)->name()=="reference_name","positional mapping updates ID but preserves reference metadata");
}

}

TEST(CatalystResolutionValidator, Visibility) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        visibility();
    });
}

TEST(CatalystResolutionValidator, NativeTypes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        native_types();
    });
}

TEST(CatalystResolutionValidator, UnionsAndCte) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        unions_and_cte();
    });
}

TEST(CatalystResolutionValidator, Scopes) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        scopes();
    });
}

TEST(CatalystResolutionValidator, Mappings) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        mappings();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
