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
#include "cspark/catalyst/analysis/validate_subquery_expression.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/sql_function_node.hpp"
#include "cspark/catalyst/optimizer/decorrelate_inner_query.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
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
const std::string category="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.";
auto literal(int value){return std::make_shared<Literal>(duckdb::Value::INTEGER(value));}
auto alias(Expr expression,const std::string &name="result"){return std::make_shared<Alias>(std::move(expression),name);}
// Metadata leaf: unknown cardinality is deliberate. No rows or scans are supplied.
class Source final:public LeafNode {
public:
    Source(Attributes output,std::optional<int64_t> rows={},bool streaming=false):output_(std::move(output)),rows_(rows),streaming_(streaming){}
    Attributes output()const override{return output_;}
    std::optional<int64_t> max_rows()const override{return rows_;}
    bool is_streaming()const override{return streaming_;}
    std::string node_name()const override{return "ValidationMetadataSource";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"metadata leaf children");return std::make_shared<Source>(output_,rows_,streaming_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"metadata leaf expressions");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &p)const override{const auto &o=static_cast<const Source&>(p);return output_==o.output_ && rows_==o.rows_ && streaming_==o.streaming_;}
    size_t parameter_hash()const override{return output_.size()+size_t(streaming_);}
private:const Attributes output_;const std::optional<int64_t> rows_;const bool streaming_;
};
class Function final:public AggregateFunction {
public:
    explicit Function(Children children):children_(std::move(children)){}
    const Children &children()const override{return children_;}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::INTEGER;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("validator requested aggregate state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("validator requested aggregate state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("validator requested aggregate state");}
    std::string node_name()const override{return "ValidationMetadataAggregate";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Function>(std::move(children));}
private:const Children children_;
};
class Random final:public NondeterministicExpression<LeafExpression> {
public:
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return false;}
    std::string node_name()const override{return "ValidationMetadataRandom";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return std::make_shared<Random>();}
};
auto aggregate(Expr argument){return std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{argument}),AggregateMode::Complete,false);}
struct Fixture {
    std::shared_ptr<AttributeReference>a=std::make_shared<AttributeReference>("outer_a",duckdb::LogicalType::INTEGER,false);
    std::shared_ptr<AttributeReference>b=std::make_shared<AttributeReference>("inner_b",duckdb::LogicalType::INTEGER,false);
    std::shared_ptr<AttributeReference>c=std::make_shared<AttributeReference>("inner_c",duckdb::LogicalType::INTEGER,false);
    Plan outer=std::make_shared<Source>(LogicalPlan::Attributes{a});
    Plan inner=std::make_shared<Source>(LogicalPlan::Attributes{b});
    auto reference()const{return std::make_shared<OuterReference>(a);}
    auto correlated(bool equality=true)const{return std::make_shared<Filter>(equality?Expr(std::make_shared<EqualTo>(b,reference())):Expr(std::make_shared<GreaterThan>(b,reference())),inner);}
    auto host(Expr expression)const{return std::make_shared<Project>(Project::ProjectList{alias(expression)},outer);}
    void exists(const Plan &query,SubqueryValidationSettings settings={})const{
        auto expression=std::make_shared<Exists>(query,Expression::Children{a});
        ValidateSubqueryExpression(settings).apply(host(expression),expression);
    }
};
// ValidateSubqueryExpression.scala:131–176; exact arity, config and aggregate checks.
void scalar_contracts() {
    Fixture f;ValidateSubqueryExpression defaults;
    auto two=std::make_shared<ScalarSubquery>(std::make_shared<Source>(LogicalPlan::Attributes{f.b,f.c}));
    error([&]{defaults.apply(f.host(two),two);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823",{{"number","2"}});
    auto zero=std::make_shared<ScalarSubquery>(std::make_shared<Source>(LogicalPlan::Attributes{}));
    error([&]{defaults.apply(f.host(zero),zero);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823",{{"number","0"}});
    auto many=std::make_shared<ScalarSubquery>(f.inner,Expression::Children{f.a});
    defaults.apply(f.host(many),many); // source single-join defaults true
    SubqueryValidationSettings strict;strict.scalar_subquery_use_single_join=false;
    error([&]{ValidateSubqueryExpression(strict).apply(f.host(many),many);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    auto one=std::make_shared<ScalarSubquery>(std::make_shared<Source>(LogicalPlan::Attributes{f.b},1),Expression::Children{f.a});
    ValidateSubqueryExpression(strict).apply(f.host(one),one);
    auto grouped=[&](bool equality){return std::make_shared<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated(equality));};
    auto safe=std::make_shared<ScalarSubquery>(grouped(true),Expression::Children{f.a});
    ValidateSubqueryExpression(strict).apply(f.host(safe),safe);
    // SQLFunctionNode is transparent to scalar aggregate discovery and correlation state.
    auto descriptor=std::make_shared<SQLFunction>(FunctionIdentifier("wrapped"),std::nullopt,
        AnnotatedType(duckdb::LogicalType::INTEGER),std::string("body"),std::nullopt,std::nullopt,
        std::nullopt,std::nullopt,false,std::map<std::string,std::string>{},std::nullopt,0);
    auto wrapped=std::make_shared<ScalarSubquery>(std::make_shared<SQLFunctionNode>(descriptor,
        std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated())),Expression::Children{f.a});
    ValidateSubqueryExpression(strict).apply(f.host(wrapped),wrapped);
    SubqueryValidationSettings old;old.decorrelate_inner_query_enabled=false;
    f.exists(std::make_shared<SQLFunctionNode>(descriptor,f.correlated()),old);
    // subquery.scala:338–359 deliberately omits SQLFunctionNode from equivalence traversal.
    // Even an inner equality does not prove GROUP BY safe across this source barrier.
    auto still_invalid=std::make_shared<ScalarSubquery>(std::make_shared<SQLFunctionNode>(descriptor,grouped(true)),Expression::Children{f.a});
    error([&]{ValidateSubqueryExpression(strict).apply(f.host(still_invalid),still_invalid);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto unsafe=std::make_shared<ScalarSubquery>(grouped(false),Expression::Children{f.a});
    error([&]{ValidateSubqueryExpression(strict).apply(f.host(unsafe),unsafe);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto legacy=strict;legacy.legacy_scalar_group_by_non_equality=true;int warnings=0;legacy.warning_sink=[&](const auto &){++warnings;};
    ValidateSubqueryExpression(legacy).apply(f.host(unsafe),unsafe);check(warnings==1,"legacy acceptance warns when nonlegacy would reject");
    auto constant_condition=std::make_shared<And>(std::make_shared<EqualTo>(f.b,literal(1)),std::make_shared<IsNotNull>(f.reference()));
    auto constant_query=std::make_shared<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{alias(aggregate(f.b))},std::make_shared<Filter>(constant_condition,f.inner));
    auto constant_scalar=std::make_shared<ScalarSubquery>(constant_query,Expression::Children{f.a});
    ValidateSubqueryExpression(strict).apply(f.host(constant_scalar),constant_scalar);
    auto no_constant=strict;no_constant.allow_group_by_column_equal_to_constant=false;
    error([&]{ValidateSubqueryExpression(no_constant).apply(f.host(constant_scalar),constant_scalar);},category+"NON_CORRELATED_COLUMNS_IN_GROUP_BY");
    auto no_aggregate=std::make_shared<ScalarSubquery>(std::make_shared<Aggregate>(Expression::Children{f.b},Aggregate::AggregateList{f.b},f.correlated()),Expression::Children{f.a});
    error([&]{ValidateSubqueryExpression(strict).apply(f.host(no_aggregate),no_aggregate);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    auto unsupported=std::make_shared<Sort>(SortOrder::Ordering{std::make_shared<SortOrder>(many,SortDirection::ascending())},true,f.outer);
    error([&]{defaults.apply(unsupported,many);},category+"UNSUPPORTED_CORRELATED_SCALAR_SUBQUERY");
    auto group_only=std::make_shared<Aggregate>(Expression::Children{many},Aggregate::AggregateList{alias(literal(1))},f.outer);
    error([&]{defaults.apply(group_only,many);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    defaults.apply(std::make_shared<Aggregate>(Expression::Children{many},Aggregate::AggregateList{alias(many)},f.outer),many);
}
// Source:237–240,267–289,389–529. Distinguish host checks from recursive path restrictions.
void correlation_paths() {
    Fixture f;
    auto projection=std::make_shared<Project>(Project::ProjectList{alias(f.reference())},f.inner);
    f.exists(projection);
    SubqueryValidationSettings old;old.decorrelate_inner_query_enabled=false;
    error([&]{f.exists(projection,old);},category+"CORRELATED_REFERENCE");
    auto no_exists=SubqueryValidationSettings{};no_exists.decorrelate_inner_query_enabled_for_exists_in=false;
    error([&]{f.exists(projection,no_exists);},category+"CORRELATED_REFERENCE");
    auto scalar_projection=std::make_shared<ScalarSubquery>(projection,Expression::Children{f.a});
    ValidateSubqueryExpression(no_exists).apply(f.host(scalar_projection),scalar_projection);
    auto joined=[&](JoinType::Ptr type,bool on_left){return std::make_shared<Join>(on_left?Plan(f.correlated()):f.inner,on_left?std::make_shared<Source>(LogicalPlan::Attributes{f.c}):Plan(f.correlated()),std::move(type));};
    f.exists(joined(std::make_shared<Inner>(),false));f.exists(joined(std::make_shared<Cross>(),false));
    f.exists(joined(std::make_shared<LeftOuter>(),true));f.exists(joined(std::make_shared<RightOuter>(),false));
    for(const auto &type:std::vector<JoinType::Ptr>{std::make_shared<LeftOuter>(),std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>(),std::make_shared<FullOuter>()})
        error([&]{f.exists(joined(type,false));},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    error([&]{f.exists(joined(std::make_shared<RightOuter>(),true));},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto aggregated=[&](bool equality){return std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},f.correlated(equality));};
    f.exists(aggregated(true),old);
    error([&]{f.exists(aggregated(false),old);},category+"CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE");
    f.exists(aggregated(false));
    auto window=std::make_shared<Window>(Window::WindowExpressions{},Expression::Children{},SortOrder::Ordering{},f.correlated(false));
    error([&]{f.exists(window,old);},category+"CORRELATED_COLUMN_IS_NOT_ALLOWED_IN_PREDICATE");
    auto illegal_aggregate=std::make_shared<Aggregate>(Expression::Children{f.reference()},Aggregate::AggregateList{alias(aggregate(f.b))},f.inner);
    error([&]{f.exists(illegal_aggregate);},category+"CORRELATED_REFERENCE");
    auto mixed=std::make_shared<Filter>(std::make_shared<IsNotNull>(std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{f.reference(),f.b}),AggregateMode::Complete,false)),f.inner);
    error([&]{f.exists(mixed);},category+"AGGREGATE_FUNCTION_MIXED_OUTER_LOCAL_REFERENCES");
    auto uni=std::make_shared<Union>(f.correlated(),f.inner);f.exists(uni);
    auto no_sets=SubqueryValidationSettings{};no_sets.decorrelate_set_ops_enabled=false;
    error([&]{f.exists(uni,no_sets);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto intersection=std::make_shared<Intersect>(f.correlated(),f.inner,false);
    error([&]{f.exists(intersection,no_sets);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto limited=Limit::apply(literal(1),f.correlated());f.exists(limited);
    auto no_limit=SubqueryValidationSettings{};no_limit.decorrelate_limit_enabled=false;
    error([&]{f.exists(limited,no_limit);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    auto offset=std::make_shared<Offset>(literal(1),f.correlated());f.exists(offset);
    auto no_offset=SubqueryValidationSettings{};no_offset.decorrelate_offset_enabled=false;
    error([&]{f.exists(offset,no_offset);},category+"ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED");
    // Source simplifies first: the literal TRUE removes the correlation path.
    auto condition=std::make_shared<Or>(Literal::true_literal(),std::make_shared<GreaterThan>(f.b,f.reference()));
    auto simplified=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{alias(aggregate(f.b))},std::make_shared<Filter>(condition,f.inner));
    f.exists(simplified,old);
}
// Source:110–129 and178–206. Metadata determinism; no UDF execution.
void outer_and_lateral() {
    Fixture f;
    auto missing=std::make_shared<AttributeReference>("missing_outer",duckdb::LogicalType::INTEGER);
    auto expr=std::make_shared<Exists>(std::make_shared<Filter>(std::make_shared<IsNotNull>(std::make_shared<OuterReference>(missing)),f.inner),Expression::Children{missing});
    error([&]{ValidateSubqueryExpression().apply(std::make_shared<Filter>(expr,f.outer),expr);},category+"CORRELATED_COLUMN_NOT_FOUND");
    auto nondeterministic=std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<Random>())},f.inner);
    auto sub=std::make_shared<LateralSubquery>(nondeterministic);
    auto join=std::make_shared<LateralJoin>(f.outer,sub,std::make_shared<Inner>(),std::nullopt);
    error([&]{ValidateSubqueryExpression().apply(join,sub);},category+"NON_DETERMINISTIC_LATERAL_SUBQUERIES");
    auto one=std::make_shared<Source>(LogicalPlan::Attributes{f.a},1);
    ValidateSubqueryExpression().apply(std::make_shared<LateralJoin>(one,sub,std::make_shared<Inner>(),std::nullopt),sub);
    auto deterministic=std::make_shared<LateralSubquery>(f.inner);
    auto nondeterministic_condition=std::make_shared<Random>();
    auto bad=std::make_shared<LateralJoin>(f.outer,deterministic,std::make_shared<Inner>(),Expr(nondeterministic_condition));
    error([&]{ValidateSubqueryExpression().apply(bad,deterministic);},category+"LATERAL_JOIN_CONDITION_NON_DETERMINISTIC");
    bool invalid_host=false;try{ValidateSubqueryExpression().apply(f.host(sub),sub);}catch(const std::logic_error &){invalid_host=true;}check(invalid_host,"lateral requires its source LateralJoin host");
}
class Checking final:public CheckAnalysis {
public:
    using CheckAnalysis::CheckAnalysis;
    mutable int calls=0;
    mutable bool throw_in_check=false;
    void check_analysis0(const Plan &)const override{++calls;if(throw_in_check)throw std::runtime_error("injected recursive check failure");}
protected:bool is_view(const std::vector<std::string> &)const override{return false;}
};
// CheckAnalysis.scala:1043–1065 ordering, including embedded recursive CTE traversal.
void check_analysis_entry_order() {
    Fixture f;Checking checker;
    auto streaming=std::make_shared<ScalarSubquery>(std::make_shared<Source>(LogicalPlan::Attributes{f.b,f.c},std::nullopt,true));
    error([&]{checker.check_subquery_expression(f.host(streaming),streaming);},"INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY","42823");
    check(checker.calls==0,"streaming gate precedes recursive check and arity validator");
    auto recursive=std::make_shared<CTERelationRef>(47,false,LogicalPlan::Attributes{},false,std::nullopt,true);
    auto rec=std::make_shared<Exists>(recursive);
    error([&]{checker.check_subquery_expression(f.host(rec),rec);},"INVALID_RECURSIVE_REFERENCE.PLACE","42836");
    check(checker.calls==0,"recursive CTE gate precedes checkAnalysis0");
    auto nested=std::make_shared<ScalarSubquery>(std::make_shared<Project>(Project::ProjectList{alias(rec)},f.inner));
    error([&]{checker.check_subquery_expression(f.host(nested),nested);},"INVALID_RECURSIVE_REFERENCE.PLACE","42836");
    check(checker.calls==0,"recursive gate enters embedded subquery plans");
    auto arity=std::make_shared<ScalarSubquery>(std::make_shared<Source>(LogicalPlan::Attributes{f.b,f.c}));
    error([&]{checker.check_subquery_expression(f.host(arity),arity);},"INVALID_SUBQUERY_EXPRESSION.SCALAR_SUBQUERY_RETURN_MORE_THAN_ONE_OUTPUT_COLUMN","42823");
    check(checker.calls==1,"recursive check precedes final validator");
    checker.throw_in_check=true;
    bool propagated=false;try{checker.check_subquery_expression(f.host(arity),arity);}catch(const std::runtime_error &e){propagated=std::string(e.what())=="injected recursive check failure";}
    check(propagated && checker.calls==2,"recursive check failure propagates before validator");
    checker.throw_in_check=false;
    auto valid=std::make_shared<ScalarSubquery>(f.inner);
    checker.check_subquery_expression(f.host(valid),valid);
    check(checker.calls==3 && !valid->plan()->analyzed(),"component check does not mark embedded plan analyzed");
    SubqueryValidationSettings strict_settings;strict_settings.scalar_subquery_use_single_join=false;
    Checking strict_checker(strict_settings);
    auto correlated=std::make_shared<ScalarSubquery>(f.inner,Expression::Children{f.a});
    error([&]{strict_checker.check_subquery_expression(f.host(correlated),correlated);},category+"MUST_AGGREGATE_CORRELATED_SCALAR_SUBQUERY");
    check(strict_checker.calls==1,"CheckAnalysis forwards its explicit subquery settings after recursive check");
}
// DecorrelateInnerQuery.scala:106–122. Cast proof comes from the real DuckDB binder.
void native_cast_and_pullup() {
    Fixture f;
    check(DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(f.b,f.reference())),"attribute equality permits pull-up");
    check(DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualNullSafe>(f.b,f.reference())),"Equality extractor includes null-safe equality");
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<GreaterThan>(f.b,f.reference())),"non-equality on inner attribute cannot pull over aggregate");
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(std::make_shared<IsNotNull>(f.b),f.reference())),"computed inner key does not imply one-to-one mapping");
    check(DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<IsNotNull>(f.reference())),"outer-only predicate has no inner attribute");
    duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);
    cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({f.b}));
    auto cast=compiler.bind_cast(std::make_shared<Cast>(f.b,duckdb::LogicalType::BIGINT));
    check(cast->native_binding() && cast->native_binding()->safe_numeric_widening,"native default integral cast proves invertibility");
    auto outer_long=std::make_shared<OuterReference>(std::make_shared<AttributeReference>("outer_long",duckdb::LogicalType::BIGINT));
    check(DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(cast,outer_long)),"native one-to-one cast accepted");
    auto narrowing=compiler.bind_cast(std::make_shared<Cast>(f.b,duckdb::LogicalType::TINYINT));
    check(!DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(narrowing,f.reference())),"native narrowing cast lacks invertibility");
    auto changed=std::make_shared<AttributeReference>("changed",duckdb::LogicalType::SMALLINT);
    auto stale=cast->with_new_children({changed});
    bool rejected=false;try{DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(stale,outer_long));}catch(const UnsupportedAnalysisPath &){rejected=true;}check(rejected,"stale native proof is explicitly refused");
    auto unbound=std::make_shared<Cast>(f.b,duckdb::LogicalType::BIGINT);
    rejected=false;try{DecorrelateInnerQuery::can_pull_up_over_agg(std::make_shared<EqualTo>(unbound,outer_long));}catch(const UnsupportedAnalysisPath &){rejected=true;}check(rejected,"unbound cast proof is explicitly refused");
}
}
int main(){try{scalar_contracts();correlation_paths();outer_and_lateral();check_analysis_entry_order();native_cast_and_pullup();std::cout<<"subquery validation contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
