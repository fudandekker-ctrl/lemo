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
#include "cspark/catalyst/analysis/resolver/resolution_validator.hpp"
#include "cspark/catalyst/analysis/resolver/expression_id_assigner.hpp"
#include "cspark/catalyst/extended_analysis_exception.hpp"
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
using Plan=LogicalPlan::Ptr;
using Names=Project::ProjectList;
void check(bool v,const char *m) { if (!v) throw std::runtime_error(m); }
auto attr(const char *name="a",d::LogicalType type=d::LogicalType::INTEGER) { return std::make_shared<AttributeReference>(name,type); }
auto input(AttributePtr a) { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); }
void valid(const Plan &p) { ResolutionValidator().validate_plan(p);check(!p->analyzed(),"validator does not mark analyzed"); }
void invalid(const Plan &p,const char *message) {
    try { ResolutionValidator().validate_plan(p); }
    catch (const ExtendedAnalysisException &e) {
        check(e.condition=="INTERNAL_ERROR" && e.plan()==p && std::string(e.what()).find(message)!=std::string::npos,"source error wrapper and original plan");
        bool has_cause=false;try { std::rethrow_if_nested(e); } catch (const std::exception &) { has_cause=true; }
        check(has_cause,"validation error retains original C++ cause");check(!p->analyzed(),"failed validation leaves analyzed false");return;
    }
    throw std::runtime_error("expected validation failure");
}
void visibility() {
    auto a=attr(),b=attr("b");auto relation=input(a);
    valid(std::make_shared<Project>(Names{a,a},relation));
    invalid(std::make_shared<Project>(Names{b},relation),"missing from attribute scope");
    auto x=std::make_shared<Alias>(a,"x");
    auto inner=std::make_shared<Project>(Names{x},relation);
    valid(std::make_shared<Project>(Names{x->to_attribute()},inner));
    invalid(std::make_shared<Project>(Names{a},inner),"missing from attribute scope");
    auto boolean=attr("flag",d::LogicalType::BOOLEAN);
    valid(std::make_shared<Filter>(boolean,input(boolean)));
    invalid(std::make_shared<Filter>(a,relation),"must be boolean");
    invalid(std::make_shared<Filter>(boolean,relation),"missing from attribute scope");
    valid(std::make_shared<Filter>(std::make_shared<IsNotNull>(a),relation));
    auto limit=std::make_shared<Literal>(d::Value(1));
    valid(std::make_shared<GlobalLimit>(limit,std::make_shared<LocalLimit>(limit,std::make_shared<Distinct>(std::make_shared<SubqueryAlias>("t",relation)))));
    valid(std::make_shared<Aggregate>(Expression::Children{a},Names{a},relation));
    invalid(std::make_shared<Aggregate>(Expression::Children{},Names{b},relation),"missing from attribute scope");
    invalid(std::make_shared<UnresolvedRelation>(std::vector<std::string>{"missing"}),"Unsupported operator");
    invalid(std::make_shared<Join>(relation,input(b),JoinType::parse("inner")),"Unsupported operator");
}
void native_types() {
    d::DuckDB db(nullptr);d::Connection connection(db);
    auto a=attr();auto b=attr("b",d::LogicalType::BOOLEAN);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({a,b}));
    auto raw=std::make_shared<GreaterThan>(a,a);
    invalid(std::make_shared<Filter>(raw,input(a)),"Input types");
    auto bound=compiler.bind_comparison(raw);
    valid(std::make_shared<Filter>(bound,input(a)));
    auto broken=bound->with_new_children({a,b});
    invalid(std::make_shared<Filter>(broken,std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b})),"Input types");
}
void unions_and_cte() {
    auto a=attr(),b=attr("b");
    valid(std::make_shared<Union>(LogicalPlan::Children{input(a),input(b)}));
    auto duplicated=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,a});
    auto other=std::make_shared<LocalRelation>(LogicalPlan::Attributes{b,b});
    valid(std::make_shared<Union>(LogicalPlan::Children{duplicated,other}));
    invalid(std::make_shared<Union>(LogicalPlan::Children{input(a),input(a)}),"Conflicting expression IDs");
    invalid(std::make_shared<Union>(LogicalPlan::Children{input(a)}),"at least 2");
    invalid(std::make_shared<Union>(LogicalPlan::Children{input(a),other}),"output length");
    invalid(std::make_shared<Union>(LogicalPlan::Children{input(a),input(attr("text",d::LogicalType::VARCHAR))}),"Unexpected type");
    auto left=attr("left",d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}}));
    auto right=attr("right",d::LogicalType::STRUCT({{"y",d::LogicalType::INTEGER}}));
    invalid(std::make_shared<Union>(LogicalPlan::Children{input(left),input(right)}),"explicitly aligned native types");
    auto aligned=attr("right",left->data_type());
    valid(std::make_shared<Union>(LogicalPlan::Children{input(left),input(aligned)}));
    auto definition=std::make_shared<CTERelationDef>(input(a));
    auto reference=std::make_shared<CTERelationRef>(definition->id(),true,LogicalPlan::Attributes{b},false);
    valid(std::make_shared<WithCTE>(reference,WithCTE::Definitions{definition}));
    invalid(reference,"ref ID is not known");
    auto duplicate_def=std::make_shared<CTERelationDef>(input(b),definition->id());
    invalid(std::make_shared<WithCTE>(std::make_shared<OneRowRelation>(),WithCTE::Definitions{definition,duplicate_def}),"Duplicate CTE relation def ID");
}
void scopes() {
    auto a=attr(),b=attr("b");AttributeScopeStack stack;
    stack.overwrite_top({a,a});check(stack.top().size()==1,"scope uses ExprId set semantics");
    try { stack.with_new_scope([&] { check(stack.top().empty(),"fresh scope starts empty");stack.overwrite_top({b});throw std::runtime_error("failure"); }); }
    catch (const std::runtime_error &) {}
    check(stack.top().contains(*a) && !stack.top().contains(*b),"scope pop on exception restores outer attributes");
}
void mappings() {
    auto a=attr(),b=attr("b");ExpressionIdAssigner assigner;
    try { assigner.map_expression(a);throw std::runtime_error("missing mapping accepted"); } catch (const CatalystInternalError &) {}
    assigner.create_mapping({a});
    check(assigner.map_expression(a)->expr_id()==a->expr_id(),"seeded leftmost attribute retains ID");
    auto alias=std::make_shared<Alias>(a,"x");TreeNodeTag<int> tag{"dataset_id"};alias->set_tag_value(tag,42);
    check(assigner.map_expression(alias)==alias,"leftmost Alias first encounter retains identity");
    auto second=assigner.map_expression(alias);
    check(second->expr_id()!=alias->expr_id() && second->get_tag_value(tag)==42,"repeated leftmost Alias gets new ID and tags");
    assigner.with_new_mapping([&] {
        check(!assigner.is_leftmost_branch(),"default child mapping is nonleftmost");assigner.create_mapping();
        auto mapped=assigner.map_expression(a);
        check(mapped->expr_id()!=a->expr_id() && assigner.map_expression(a)->expr_id()==mapped->expr_id(),"fresh branch remaps attributes consistently");
        auto x=assigner.map_expression(alias);auto y=assigner.map_expression(alias);
        check(x->expr_id()!=y->expr_id(),"nonleftmost Aliases regenerate on every encounter");
        try { assigner.create_mapping();throw std::runtime_error("mapping overwritten"); } catch (const CatalystInternalError &) {}
    });
    check(assigner.is_leftmost_branch() && assigner.map_expression(a)->expr_id()==a->expr_id(),"child scope restores parent mapping");
    try { assigner.with_new_mapping(true,[&] { check(assigner.is_leftmost_branch(),"nested leftmost propagation");throw std::runtime_error("expected"); }); } catch (const std::runtime_error &) {}
    check(assigner.is_leftmost_branch(),"exception restores mapping stack");
    ExpressionIdAssigner positional;
    positional.create_mapping({b},LogicalPlan::Attributes{a});
    auto renamed=a->with_name("reference_name");
    check(positional.map_expression(renamed)->expr_id()==b->expr_id() && positional.map_expression(renamed)->name()=="reference_name","positional mapping updates ID but preserves reference metadata");
}

}
int main() {
    try { visibility();native_types();unions_and_cte();scopes();mappings();std::cout<<"Resolution validation contracts passed\n";return 0; }
    catch (const std::exception &e) { std::cerr<<e.what()<<'\n';return 1; }
}
