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
#include "lemo/catalyst/analysis/validate_subquery_expression.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/sql_function_node.hpp"
#include "lemo/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan=LogicalPlan::Ptr;
using Expr=Expression::Ptr;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void error(F action,const std::string &condition,const std::string &state="0A000",const std::map<std::string,std::string> &parameters={}) {
    try{action();}catch(const AnalysisException &e){
        check(e.condition==condition && e.sql_state==state,"structured validation error");
        for(const auto &entry:parameters)check(e.parameters.at(entry.first)==entry.second,"structured validation parameter");
        return;
    }
    throw std::runtime_error("expected validation error: "+condition);
}
class Counter final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int> fields;};friend struct lemo::catalyst::NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &){return {{0}};}
public:Counter(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);fields_.Trace(v);}void increment()const{++fields_.get<0>();}int value()const{return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
const std::string category="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.";
auto literal(int value){return make_node<Literal>(duckdb::Value::INTEGER(value));}
auto alias(Expr expression,const std::string &name="result"){return make_node<Alias>(std::move(expression),name);}
// Metadata leaf: unknown cardinality is deliberate. No rows or scans are supplied.
class Source final:public LeafNode {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<std::vector<cppgc::Member<const Attribute>>,std::optional<int64_t>,bool> fields;};friend struct lemo::catalyst::NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,std::optional<int64_t> rows={},bool streaming=false){auto origin=capture_origin();auto children=prepare_children(access,Children{});return {std::move(origin),std::move(children),{FieldCodec<Attributes>::store(access,std::move(output)),rows,streaming}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access,fields_.get<0>());}
    std::optional<int64_t> max_rows()const override{return fields_.get<1>();}
    bool is_streaming()const override{return fields_.get<2>();}
    std::string node_name()const override{return "ValidationMetadataSource";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"metadata leaf children");return make_node<Source>(output(),max_rows(),is_streaming());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"metadata leaf expressions");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &p)const override{const auto &o=static_cast<const Source&>(p);return output()==o.output() && max_rows()==o.max_rows() && is_streaming()==o.is_streaming();}
    size_t parameter_hash()const override{return output().size()+size_t(is_streaming());}
private:PlanningFields<std::vector<cppgc::Member<const Attribute>>,std::optional<int64_t>,bool> fields_;
};
class Function final:public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(children))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::INTEGER;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("validator requested aggregate state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("validator requested aggregate state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("validator requested aggregate state");}
    std::string node_name()const override{return "ValidationMetadataAggregate";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return make_node<Function>(std::move(children));}
private:PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};
class Random final:public NondeterministicExpression<LeafExpression> {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct lemo::catalyst::NodeFactory<Random>;static GCArgs prepare(PlanningOwnerAccess &access){auto origin=capture_origin();return {std::move(origin),prepare_children(access,Children{})};}
public:
    Random(PlanningOwnerAccess &access,GCArgs &&args)noexcept:NondeterministicExpression<LeafExpression>(access,std::move(args.origin),std::move(args.children)){}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return false;}
    std::string node_name()const override{return "ValidationMetadataRandom";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return make_node<Random>();}
};
auto aggregate(Expr argument){return make_node<AggregateExpression>(make_node<Function>(Expression::Children{argument}),AggregateMode::Complete,false);}
struct Fixture {
    PlanningBorrow<const AttributeReference>a=make_node<AttributeReference>("outer_a",duckdb::LogicalType::INTEGER,false);
    PlanningBorrow<const AttributeReference>b=make_node<AttributeReference>("inner_b",duckdb::LogicalType::INTEGER,false);
    PlanningBorrow<const AttributeReference>c=make_node<AttributeReference>("inner_c",duckdb::LogicalType::INTEGER,false);
    Plan outer=make_node<Source>(LogicalPlan::Attributes{a});
    Plan inner=make_node<Source>(LogicalPlan::Attributes{b});
    auto reference()const{return make_node<OuterReference>(a);}
    auto correlated(bool equality=true)const{return make_node<Filter>(equality?Expr(make_node<EqualTo>(b,reference())):Expr(make_node<GreaterThan>(b,reference())),inner);}
    auto host(Expr expression)const{return make_node<Project>(Project::ProjectList{alias(expression)},outer);}
    void exists(const Plan &query,SubqueryValidationSettings settings={})const{
        auto expression=make_node<Exists>(query,Expression::Children{a});
        make_node<ValidateSubqueryExpression>(settings)->apply(host(expression),expression);
    }
};
// ValidateSubqueryExpression.scala:131–176; exact arity, config and aggregate checks.
void scalar_contracts() {
    Fixture f;auto defaults=make_node<ValidateSubqueryExpression>();
    auto two=make_node<ScalarSubquery>(make_node<Source>(LogicalPlan::Attributes{f.b,f.c}));
    error([&]{defaults->apply(f.host(two),two);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823",{{"number","2"}});
    auto zero=make_node<ScalarSubquery>(make_node<Source>(LogicalPlan::Attributes{}));
    error([&]{defaults->apply(f.host(zero),zero);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823",{{"number","0"}});
    auto many=make_node<ScalarSubquery>(f.inner,Expression::Children{f.a});
    defaults->apply(f.host(many),many); // source single-join defaults true
    SubqueryValidationSettings strict;strict.scalar_subquery_use_single_join=false;
    error([&]{make_node<ValidateSubqueryExpression>(strict)->apply(f.host(many),many);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    auto one=make_node<ScalarSubquery>(make_node<Source>(LogicalPlan::Attributes{f.b},1),Expression::Children{f.a});
    make_node<ValidateSubqueryExpression>(strict)->apply(f.host(one),one);
    auto grouped=[&](bool equality){return make_node<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated(equality));};
    auto safe=make_node<ScalarSubquery>(grouped(true),Expression::Children{f.a});
    make_node<ValidateSubqueryExpression>(strict)->apply(f.host(safe),safe);
    // SQLFunctionNode is transparent to scalar aggregate discovery and correlation state.
    auto descriptor=std::make_shared<SQLFunction>(FunctionIdentifier("wrapped"),std::nullopt,
        AnnotatedType(duckdb::LogicalType::INTEGER),std::string("body"),std::nullopt,std::nullopt,
        std::nullopt,std::nullopt,false,std::map<std::string,std::string>{},std::nullopt,0);
    auto wrapped=make_node<ScalarSubquery>(make_node<SQLFunctionNode>(descriptor,
        make_node<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated())),Expression::Children{f.a});
    make_node<ValidateSubqueryExpression>(strict)->apply(f.host(wrapped),wrapped);
    SubqueryValidationSettings old;old.decorrelate_inner_query_enabled=false;
    f.exists(make_node<SQLFunctionNode>(descriptor,f.correlated()),old);
    // subquery.scala:338–359 deliberately omits SQLFunctionNode from equivalence traversal.
    // Even an inner equality does not prove GROUP BY safe across this source barrier.
    auto still_invalid=make_node<ScalarSubquery>(make_node<SQLFunctionNode>(descriptor,grouped(true)),Expression::Children{f.a});
    error([&]{make_node<ValidateSubqueryExpression>(strict)->apply(f.host(still_invalid),still_invalid);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto unsafe=make_node<ScalarSubquery>(grouped(false),Expression::Children{f.a});
    error([&]{make_node<ValidateSubqueryExpression>(strict)->apply(f.host(unsafe),unsafe);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto legacy=strict;legacy.legacy_scalar_group_by_non_equality=true;auto warnings=make_node<Counter>();auto access=CurrentAccess::get();legacy.warning_sink=PlanningClosure<void(const std::string &)>::make(access,warnings,[](PlanningOwnerAccess &,const PlanningBorrow<const Counter> &counter,const std::string &){counter->increment();});
    make_node<ValidateSubqueryExpression>(legacy)->apply(f.host(unsafe),unsafe);check(warnings->value()==1,"legacy acceptance warns when nonlegacy would reject");
    auto constant_condition=make_node<And>(make_node<EqualTo>(f.b,literal(1)),make_node<IsNotNull>(f.reference()));
    auto constant_query=make_node<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{alias(aggregate(f.b))},make_node<Filter>(constant_condition,f.inner));
    auto constant_scalar=make_node<ScalarSubquery>(constant_query,Expression::Children{f.a});
    make_node<ValidateSubqueryExpression>(strict)->apply(f.host(constant_scalar),constant_scalar);
    auto no_constant=strict;no_constant.allow_group_by_column_equal_to_constant=false;
    error([&]{make_node<ValidateSubqueryExpression>(no_constant)->apply(f.host(constant_scalar),constant_scalar);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto no_aggregate=make_node<ScalarSubquery>(make_node<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.correlated()),Expression::Children{f.a});
    error([&]{make_node<ValidateSubqueryExpression>(strict)->apply(f.host(no_aggregate),no_aggregate);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    auto unsupported=make_node<Sort>(SortOrder::Ordering{make_node<SortOrder>(many,SortDirection::ascending())},true,f.outer);
    error([&]{defaults->apply(unsupported,many);},category+"UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY");
    auto group_only=make_node<Aggregate>(Expression::Children{many},Aggregate::AggregateList{alias(literal(1))},f.outer);
    error([&]{defaults->apply(group_only,many);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    defaults->apply(make_node<Aggregate>(Expression::Children{many},Aggregate::AggregateList{alias(many)},f.outer),many);
}
// Source:237–240,267–289,389–529. Distinguish host checks from recursive path restrictions.
void correlation_paths() {
    Fixture f;
    auto projection=make_node<Project>(Project::ProjectList{alias(f.reference())},f.inner);
    f.exists(projection);
    SubqueryValidationSettings old;old.decorrelate_inner_query_enabled=false;
    error([&]{f.exists(projection,old);},category+"CORRELATED_REFERENCE");
    auto no_exists=SubqueryValidationSettings{};no_exists.decorrelate_inner_query_enabled_for_exists_in=false;
    error([&]{f.exists(projection,no_exists);},category+"CORRELATED_REFERENCE");
    auto scalar_projection=make_node<ScalarSubquery>(projection,Expression::Children{f.a});
    make_node<ValidateSubqueryExpression>(no_exists)->apply(f.host(scalar_projection),scalar_projection);
    auto joined=[&](JoinType::Ptr type,bool on_left){return make_node<Join>(on_left?Plan(f.correlated()):f.inner,on_left?make_node<Source>(LogicalPlan::Attributes{f.c}):Plan(f.correlated()),std::move(type));};
    f.exists(joined(make_node<Inner>(),false));f.exists(joined(make_node<Cross>(),false));
    f.exists(joined(make_node<LeftOuter>(),true));f.exists(joined(make_node<RightOuter>(),false));
    for(const auto &type:std::vector<JoinType::Ptr>{make_node<LeftOuter>(),make_node<LeftSemi>(),make_node<LeftAnti>(),make_node<FullOuter>()})
        error([&]{f.exists(joined(type,false));},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    error([&]{f.exists(joined(make_node<RightOuter>(),true));},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto aggregated=[&](bool equality){return make_node<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated(equality));};
    f.exists(aggregated(true),old);
    error([&]{f.exists(aggregated(false),old);},category+"CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE");
    f.exists(aggregated(false));
    auto window=make_node<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},f.correlated(false));
    error([&]{f.exists(window,old);},category+"CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE");
    auto illegal_aggregate=make_node<Aggregate>(Expression::Children{f.reference()},Aggregate::AggregateList{alias(aggregate(f.b))},f.inner);
    error([&]{f.exists(illegal_aggregate);},category+"CORRELATED_REFERENCE");
    auto mixed=make_node<Filter>(make_node<IsNotNull>(make_node<AggregateExpression>(make_node<Function>(Expression::Children{f.reference(),f.b}),AggregateMode::Complete,false)),f.inner);
    error([&]{f.exists(mixed);},category+"AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES");
    auto uni=make_node<Union>(f.correlated(),f.inner);f.exists(uni);
    auto no_sets=SubqueryValidationSettings{};no_sets.decorrelate_set_ops_enabled=false;
    error([&]{f.exists(uni,no_sets);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto intersection=make_node<Intersect>(f.correlated(),f.inner,false);
    error([&]{f.exists(intersection,no_sets);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto limited=Limit::apply(literal(1),f.correlated());f.exists(limited);
    auto no_limit=SubqueryValidationSettings{};no_limit.decorrelate_limit_enabled=false;
    error([&]{f.exists(limited,no_limit);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto offset=make_node<Offset>(literal(1),f.correlated());f.exists(offset);
    auto no_offset=SubqueryValidationSettings{};no_offset.decorrelate_offset_enabled=false;
    error([&]{f.exists(offset,no_offset);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    // Source simplifies first: the literal TRUE removes the correlation path.
    auto condition=make_node<Or>(Literal::true_literal(),make_node<GreaterThan>(f.b,f.reference()));
    auto simplified=make_node<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},make_node<Filter>(condition,f.inner));
    f.exists(simplified,old);
}
// Source:110–129 and178–206. Metadata determinism; no UDF execution.
void outer_and_lateral() {
    Fixture f;
    auto missing=make_node<AttributeReference>("missing_outer",duckdb::LogicalType::INTEGER);
    auto expr=make_node<Exists>(make_node<Filter>(make_node<IsNotNull>(make_node<OuterReference>(missing)),f.inner),Expression::Children{missing});
    error([&]{make_node<ValidateSubqueryExpression>()->apply(make_node<Filter>(expr,f.outer),expr);},category+"CORRELATED_COLUMN_NOT_FOUND");
    auto nondeterministic=make_node<Project>(Project::ProjectList{alias(make_node<Random>())},f.inner);
    auto sub=make_node<LateralSubquery>(nondeterministic);
    auto join=make_node<LateralJoin>(f.outer,sub,make_node<Inner>(),std::nullopt);
    error([&]{make_node<ValidateSubqueryExpression>()->apply(join,sub);},category+"NON_DETERMINISTIC_LATERAL_SUBQUERIES");
    auto one=make_node<Source>(LogicalPlan::Attributes{f.a},1);
    make_node<ValidateSubqueryExpression>()->apply(make_node<LateralJoin>(one,sub,make_node<Inner>(),std::nullopt),sub);
    auto deterministic=make_node<LateralSubquery>(f.inner);
    auto nondeterministic_condition=make_node<Random>();
    auto bad=make_node<LateralJoin>(f.outer,deterministic,make_node<Inner>(),Expr(nondeterministic_condition));
    error([&]{make_node<ValidateSubqueryExpression>()->apply(bad,deterministic);},category+"LATERAL_JOIN_CONDITION_NON_DETERMINISTIC");
    bool invalid_host=false;try{make_node<ValidateSubqueryExpression>()->apply(f.host(sub),sub);}catch(const std::logic_error &){invalid_host=true;}check(invalid_host,"lateral requires its source LateralJoin host");
}
class Checking final:public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    struct GCArgs{GCBase base;std::tuple<int,bool> fields;};friend struct lemo::catalyst::NodeFactory<Checking>;static GCArgs prepare(PlanningOwnerAccess &access,SubqueryValidationSettings settings={}){return {prepare_base(access,std::move(settings),CheckAnalysisSettings{}),{0,false}};}
public:
    Checking(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);fields_.Trace(v);}
    int calls()const{return fields_.get<0>();}void throw_in_check(bool value)const{fields_.get<1>()=value;}
    void check_analysis0(const Plan &)const override{++fields_.get<0>();if(fields_.get<1>())throw std::runtime_error("injected recursive check failure");}
protected:bool is_view(const std::vector<std::string> &)const override{return false;}
private:mutable PlanningFields<int,bool> fields_;
};
// CheckAnalysis.scala:1043–1065 ordering, including embedded recursive CTE traversal.
void check_analysis_entry_order() {
    Fixture f;auto checker=make_node<Checking>();
    auto streaming=make_node<ScalarSubquery>(make_node<Source>(LogicalPlan::Attributes{f.b,f.c},std::nullopt,true));
    error([&]{checker->check_subquery_expression(f.host(streaming),streaming);},"INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY","42823");
    check(checker->calls()==0,"streaming gate precedes recursive check and arity validator");
    auto recursive=make_node<CTERelationRef>(47,false,LogicalPlan::Attributes{},false,std::nullopt,true);
    auto rec=make_node<Exists>(recursive);
    error([&]{checker->check_subquery_expression(f.host(rec),rec);},"INVALID_RECURSIVE_REFERENCE.PLACE","42836");
    check(checker->calls()==0,"recursive CTE gate precedes checkAnalysis0");
    auto nested=make_node<ScalarSubquery>(make_node<Project>(Project::ProjectList{alias(rec)},f.inner));
    error([&]{checker->check_subquery_expression(f.host(nested),nested);},"INVALID_RECURSIVE_REFERENCE.PLACE","42836");
    check(checker->calls()==0,"recursive gate enters embedded subquery plans");
    auto arity=make_node<ScalarSubquery>(make_node<Source>(LogicalPlan::Attributes{f.b,f.c}));
    error([&]{checker->check_subquery_expression(f.host(arity),arity);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823");
    check(checker->calls()==1,"recursive check precedes final validator");
    checker->throw_in_check(true);
    bool propagated=false;try{checker->check_subquery_expression(f.host(arity),arity);}catch(const std::runtime_error &e){propagated=std::string(e.what())=="injected recursive check failure";}
    check(propagated && checker->calls()==2,"recursive check failure propagates before validator");
    checker->throw_in_check(false);
    auto valid=make_node<ScalarSubquery>(f.inner);
    checker->check_subquery_expression(f.host(valid),valid);
    check(checker->calls()==3 && !valid->plan()->analyzed(),"component check does not mark embedded plan analyzed");
    SubqueryValidationSettings strict_settings;strict_settings.scalar_subquery_use_single_join=false;
    auto strict_checker=make_node<Checking>(strict_settings);
    auto correlated=make_node<ScalarSubquery>(f.inner,Expression::Children{f.a});
    error([&]{strict_checker->check_subquery_expression(f.host(correlated),correlated);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    check(strict_checker->calls()==1,"CheckAnalysis forwards its explicit subquery settings after recursive check");
}
// DecorrelateInnerQuery.scala:106–122. Cast proof comes from the real DuckDB binder.
void native_cast_and_pullup() {
    Fixture f;
    check(DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(f.b,f.reference())),"attribute equality permits pull-up");
    check(DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualNullSafe>(f.b,f.reference())),"Equality extractor includes null-safe equality");
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(make_node<GreaterThan>(f.b,f.reference())),"non-equality on inner attribute cannot pull over aggregate");
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(make_node<IsNotNull>(f.b),f.reference())),"computed inner key does not imply one-to-one mapping");
    check(DecorrelateInnerQuery::can_pull_up_over_agg(make_node<IsNotNull>(f.reference())),"outer-only predicate has no inner attribute");
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({f.b}));
    auto cast=compiler.bind_cast(make_node<Cast>(f.b,duckdb::LogicalType::BIGINT));
    check(cast->native_binding() && cast->native_binding()->safe_numeric_widening,"native default integral cast proves invertibility");
    auto outer_long=make_node<OuterReference>(make_node<AttributeReference>("outer_long",duckdb::LogicalType::BIGINT));
    check(DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(cast,outer_long)),"native one-to-one cast accepted");
    auto narrowing=compiler.bind_cast(make_node<Cast>(f.b,duckdb::LogicalType::TINYINT));
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(narrowing,f.reference())),"native narrowing cast lacks invertibility");
    auto changed=make_node<AttributeReference>("changed",duckdb::LogicalType::SMALLINT);
    auto stale=cast->with_new_children({changed});
    bool rejected=false;try{DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(stale,outer_long));}catch(const UnsupportedAnalysisPath &){rejected=true;}check(rejected,"stale native proof is explicitly refused");
    auto unbound=make_node<Cast>(f.b,duckdb::LogicalType::BIGINT);
    rejected=false;try{DecorrelateInnerQuery::can_pull_up_over_agg(make_node<EqualTo>(unbound,outer_long));}catch(const UnsupportedAnalysisPath &){rejected=true;}check(rejected,"unbound cast proof is explicitly refused");
}
}

TEST(CatalystValidateSubqueryExpression, ScalarContracts) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { scalar_contracts(); });
}

TEST(CatalystValidateSubqueryExpression, CorrelationPaths) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { correlation_paths(); });
}

TEST(CatalystValidateSubqueryExpression, OuterAndLateral) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { outer_and_lateral(); });
}

TEST(CatalystValidateSubqueryExpression, CheckAnalysisEntryOrder) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { check_analysis_entry_order(); });
}

TEST(CatalystValidateSubqueryExpression, NativeCastAndPullup) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { native_cast_and_pullup(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
