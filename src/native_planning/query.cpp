#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/plan/statement.hpp"
#include "lemo/common/floating_point.hpp"
#include <duckdb/common/types/uuid.hpp>
#include "query_internal.hpp"
#include "lemo/plan/native_scalar.hpp"
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/plan/native_range.hpp"
#include "lemo/plan/native_subquery.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include "lemo/common/integer_series.hpp"
#include "lemo/common/startup_trace.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/parser/parsed_data/create_table_function_info.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/client_context_state.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/common/enums/optimizer_type.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/parser/query_node/select_node.hpp>
#include <duckdb/parser/query_node/set_operation_node.hpp>
#include <duckdb/parser/tableref/subqueryref.hpp>
#include <duckdb/parser/tableref/basetableref.hpp>
#include <duckdb/parser/tableref/emptytableref.hpp>
#include <duckdb/parser/tableref/expressionlistref.hpp>
#include <duckdb/parser/tableref/table_function_ref.hpp>
#include <duckdb/parser/literal.hpp>
#include <duckdb/parser/common_table_expression_info.hpp>
#include <duckdb/parser/result_modifier.hpp>
#include <duckdb/parser/tableref/joinref.hpp>
#include <duckdb/parser/expression/columnref_expression.hpp>
#include <duckdb/parser/expression/star_expression.hpp>
#include <duckdb/parser/expression/constant_expression.hpp>
#include <duckdb/parser/expression/comparison_expression.hpp>
#include <duckdb/parser/expression/conjunction_expression.hpp>
#include <duckdb/parser/expression/operator_expression.hpp>
#include <duckdb/parser/expression/cast_expression.hpp>
#include <duckdb/parser/expression/function_expression.hpp>
#include <duckdb/parser/expression/case_expression.hpp>
#include <duckdb/parser/expression/window_expression.hpp>
#include <duckdb/parser/expression/subquery_expression.hpp>
#include <algorithm>
#include <functional>
#include <set>
#include <map>
#include <sstream>
#include <iomanip>
#include <stdexcept>

namespace lemo {
namespace {
namespace d=duckdb;
void require(bool ok,const char *message) {if(!ok)throw std::invalid_argument(message);}
d::LogicalType value_type(DataType type) {return decode_duckdb_type(type);}
d::unique_ptr<d::ParsedExpression> range_calendar(const CalendarOffset &value,
    const std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> &factor) {
    require(value.infinity==0,"native RANGE interval infinity is unsupported");
    if(value.operation==0)return d::ConstantExpression::FromValue(d::Value::INTERVAL(value.months,value.days,value.micros));
    if(value.operation==1)return d::ConstantExpression::FromValue(d::Value(d::LogicalType::INTERVAL));
    d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
    for(const auto &child:value.arguments)arguments.push_back(range_calendar(child,factor));
    if(value.factor)arguments.push_back(factor(*value.factor));
    const auto name=value.operation==2?"+":value.operation==3 || value.operation==4?"-":value.operation==5?"*":value.operation==6?"/":nullptr;
    require(name,"native RANGE interval operation");
    return d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(arguments),nullptr,nullptr,false,true);
}
d::unique_ptr<d::ParsedExpression> range_numeric(const std::string &lexeme) {
    require(canonical_native_range_numeric(lexeme)==lexeme,"noncanonical native RANGE numeric literal");
    if(lexeme.empty())return d::ConstantExpression::FromValue(d::Value(d::LogicalType::DECIMAL(38,0)));
    const auto begin=lexeme[0]=='-'?size_t(1):size_t(0),point=lexeme.find('.');
    const auto integer_end=point==std::string::npos?lexeme.size():point;
    const auto scale=point==std::string::npos?size_t(0):lexeme.size()-point-1;
    const auto integers=integer_end-begin==1 && lexeme[begin]=='0'?size_t(0):integer_end-begin;
    const auto width=std::max<size_t>(1,integers+scale);
    require(width<=38 && scale<=width,"native RANGE numeric precision");
    return d::ConstantExpression::FromValue(d::Value(lexeme).DefaultCastAs(d::LogicalType::DECIMAL(static_cast<uint8_t>(width),static_cast<uint8_t>(scale))));
}
// Keep COUNT compatibility inside native aggregate inputs. Filtering the
// relation itself would remove groups whose arguments are all NULL.
void count_compat_arguments(d::vector<d::unique_ptr<d::ParsedExpression>> &arguments,
    d::unique_ptr<d::ParsedExpression> &filter,bool distinct) {
    for(const auto &argument:arguments) {
        d::vector<d::unique_ptr<d::ParsedExpression>> child;child.push_back(argument->Copy());
        auto present=d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL,std::move(child));
        if(filter)filter=d::make_uniq<d::ConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,std::move(filter),std::move(present));
        else filter=std::move(present);
    }
    if(distinct) {
        // A native comparison key preserves tuple equality (including NaN and
        // signed zero) without introducing a private STRUCT boundary. The
        // existing NULL filter still defines COUNT's all-arguments-present rule.
        d::vector<d::unique_ptr<d::ParsedExpression>> keys;
        for (auto &argument : arguments) {
            keys.push_back(std::move(argument));
            keys.push_back(d::ConstantExpression::FromValue(d::Value("ASC NULLS FIRST")));
        }
        arguments.clear();
        arguments.push_back(d::make_uniq<d::FunctionExpression>(d::Identifier("create_sort_key"), std::move(keys)));
    } else arguments.clear();
}
struct NativeExpressionScope {
    std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> special;
};
d::unique_ptr<d::ParsedExpression> expression(const Expression &value,bool unqualified=false,const std::vector<NativeQueryWindow> *windows=nullptr,const std::vector<NativeQueryAggregate> *aggregates=nullptr,bool binder_types=false,const NativeExpressionScope *scope=nullptr) {
    require(bool(value),"missing native Query expression");
    using E=ExpressionKind;
    if(scope && !(unqualified && value->kind==E::Column)){auto special=scope->special(value);if(special)return special;}
    if(value->kind==E::Scalar && value->name=="__cspark_native_analysis_numeric") {
        require(value->children.size()==1 && value->children[0]->kind==E::TextLiteral,"native analysis numeric signature");
        const auto &lexeme=value->children[0]->name;
        if(lexeme.empty())return d::ConstantExpression::Null();
        // Literal kind alone does not force DECIMAL: NumberToValue examines
        // the text. A decimal point with scale zero preserves whole NUMERIC
        // values (including 38 digits) without adding a fractional digit.
        return d::ConstantExpression::FromLiteral(d::Literal::Number(lexeme.find('.')==std::string::npos?lexeme+".":lexeme));
    }
    if(value->kind==E::Scalar && value->name=="__cspark_native_analysis_expression") {
        require(value->integer>0 && value->children.size()==1,"native analysis observer signature");
        d::vector<d::unique_ptr<d::ParsedExpression>> children;
        children.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(value->integer)));
        children.push_back(expression(value->children[0],unqualified,windows,aggregates,binder_types,scope));
        return d::make_uniq<d::FunctionExpression>(d::Identifier("__cspark_observe_type"),std::move(children));
    }
    if(value->kind==E::Scalar && value->name=="__cspark_native_range_numeric") {
        require(value->children.size()==1 && value->children[0]->kind==E::TextLiteral,"native RANGE numeric literal");
        return range_numeric(value->children[0]->name);
    }
    if(value->kind==E::Scalar && value->name=="__cspark_native_aggregate") {
        require(aggregates && value->children.empty() && value->integer>0 && uint64_t(value->integer)<=aggregates->size(),
            "native aggregate reference");
        const auto &call=aggregates->at(static_cast<size_t>(value->integer-1));
        d::vector<d::unique_ptr<d::ParsedExpression>> children;
        for(const auto &arg:call.arguments)children.push_back(expression(arg,unqualified,nullptr,nullptr,binder_types,scope));
        auto filter=call.filter?expression(call.filter,unqualified,nullptr,nullptr,binder_types,scope):nullptr;
        const bool compatible=native_count_compat(call.function,call.arguments.size());
        if(compatible)count_compat_arguments(children,filter,call.distinct);
        const auto name=compatible?(call.distinct?"count":"count_star"):call.function;
        return d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(children),std::move(filter),nullptr,call.distinct);
    }
    if(value->kind==E::Scalar && value->name=="__cspark_native_window") {
        require(windows && value->integer>0 && uint64_t(value->integer)<=windows->size(),"native window reference");
        const auto &call=windows->at(static_cast<size_t>(value->integer-1));
        const bool compatible=native_count_compat(call.function,call.arguments.size());
        auto result=d::make_uniq<d::WindowExpression>("","",compatible?"count_star":call.function);
        d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
        for(const auto &arg:call.arguments)arguments.push_back(expression(arg,unqualified,windows,aggregates,binder_types,scope));
        auto filter=call.filter?expression(call.filter,unqualified,windows,aggregates,binder_types,scope):nullptr;
        if(compatible)count_compat_arguments(arguments,filter,false);
        for(auto &argument:arguments)result->GetArgumentsMutable().emplace_back(std::move(argument));
        result->FilterMutable()=std::move(filter);
        for(const auto &partition:call.partitions)result->PartitionsMutable().push_back(expression(partition,unqualified,windows,aggregates,binder_types,scope));
        for(const auto &order:call.order)result->OrderByMutable().emplace_back(
            order.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
            order.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,expression(order.expression,unqualified,windows,aggregates,binder_types,scope));
        const auto boundary=[&](NativeWindowBoundary kind) {
            using U=NativeWindowFrameUnit;
            switch(kind) {
            case NativeWindowBoundary::UnboundedPreceding:return d::WindowBoundary::UNBOUNDED_PRECEDING;
            case NativeWindowBoundary::Preceding:
                if(call.frame_unit==U::Range)return d::WindowBoundary::EXPR_PRECEDING_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::EXPR_PRECEDING_GROUPS:d::WindowBoundary::EXPR_PRECEDING_ROWS;
            case NativeWindowBoundary::CurrentRow:
                if(call.frame_unit==U::Range)return d::WindowBoundary::CURRENT_ROW_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::CURRENT_ROW_GROUPS:d::WindowBoundary::CURRENT_ROW_ROWS;
            case NativeWindowBoundary::Following:
                if(call.frame_unit==U::Range)return d::WindowBoundary::EXPR_FOLLOWING_RANGE;
                return call.frame_unit==U::Groups?d::WindowBoundary::EXPR_FOLLOWING_GROUPS:d::WindowBoundary::EXPR_FOLLOWING_ROWS;
            case NativeWindowBoundary::UnboundedFollowing:return d::WindowBoundary::UNBOUNDED_FOLLOWING;
            }
            throw std::invalid_argument("native window boundary");
        };
        switch(call.exclusion) {
        case NativeWindowExclusion::NoOthers:result->WindowExcludeMutable()=d::WindowExcludeMode::NO_OTHER;break;
        case NativeWindowExclusion::CurrentRow:result->WindowExcludeMutable()=d::WindowExcludeMode::CURRENT_ROW;break;
        case NativeWindowExclusion::Group:result->WindowExcludeMutable()=d::WindowExcludeMode::GROUP;break;
        case NativeWindowExclusion::Ties:result->WindowExcludeMutable()=d::WindowExcludeMode::TIES;break;
        }
        result->WindowStartMutable()=boundary(call.start);result->WindowEndMutable()=boundary(call.end);
        const auto offset=[&](bool start)->d::unique_ptr<d::ParsedExpression> {
            const auto &numeric=start?call.start_expression:call.end_expression;
            const auto &calendar=start?call.start_calendar:call.end_calendar;
            if(calendar)return range_calendar(*calendar,[&](const Expression &value){return expression(value,unqualified,windows,aggregates,binder_types,scope);});
            if(numeric)return expression(numeric,unqualified,windows,aggregates,binder_types,scope);
            return d::ConstantExpression::FromValue(d::Value::BIGINT(static_cast<int64_t>(start?call.start_offset:call.end_offset)));
        };
        if(call.start==NativeWindowBoundary::Preceding || call.start==NativeWindowBoundary::Following)result->StartExprMutable()=offset(true);
        if(call.end==NativeWindowBoundary::Preceding || call.end==NativeWindowBoundary::Following)result->EndExprMutable()=offset(false);
        if(call.function=="ntile")return d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(result));
        return result;
    }
    if(value->kind==E::Column) {
        if(unqualified)return d::make_uniq<d::ColumnRefExpression>(d::Identifier(value->name));
        return d::make_uniq<d::ColumnRefExpression>(d::vector<d::Identifier>{d::Identifier("s"+std::to_string(value->relation_id)),d::Identifier(value->name)});
    }
    if(value->kind==E::Integer)return d::ConstantExpression::FromValue(d::Value::BIGINT(value->integer).DefaultCastAs(value_type(value->type)));
    if(value->kind==E::DecimalLiteral || value->kind==E::DoubleLiteral)
        return d::ConstantExpression::FromValue(d::Value(value->name).DefaultCastAs(value_type(value->type)));
    if(value->kind==E::BooleanLiteral)return d::ConstantExpression::FromValue(d::Value::BOOLEAN(value->integer));
    if(value->kind==E::TextLiteral)return d::ConstantExpression::FromValue(d::Value(value->name));
    if(value->kind==E::Null) {
        const auto type=native_source_definition({1,"literal",{{1,"v",value->type,true}}}).types[0];
        return d::ConstantExpression::FromValue(d::Value(type));
    }
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    for(const auto &child:value->children)args.push_back(expression(child,unqualified,windows,aggregates,binder_types,scope));
    if(value->kind==E::Add || value->kind==E::Subtract || value->kind==E::Multiply || value->kind==E::Divide) {
        const auto integer=[](TypeKind kind) {
            return kind==TypeKind::TinyInt || kind==TypeKind::SmallInt || kind==TypeKind::Integer || kind==TypeKind::BigInt ||
                kind==TypeKind::UTinyInt || kind==TypeKind::USmallInt || kind==TypeKind::UInteger || kind==TypeKind::UBigInt;
        };
        const char *name=value->kind==E::Add?"+":value->kind==E::Subtract?"-":value->kind==E::Multiply?"*":
            binder_types?"/":integer(value->type.kind)?"//":"/";
        auto result=d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(args),nullptr,nullptr,false,true);
        // PG's nominal NUMERIC result can lack a fixed typmod. Keep DuckDB's
        // bound intermediate precision; only a real outer CAST may narrow it.
        return result;
    }
    if(value->kind==E::Coalesce)
        return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_COALESCE,std::move(args));
    if(value->kind==E::Case) {
        auto result=d::make_uniq<d::CaseExpression>();
        for(size_t i=0;i+1<args.size();i+=2)result->CaseChecksMutable().push_back({std::move(args[i]),std::move(args[i+1])});
        result->ElseMutable()=std::move(args.back());return result;
    }
    if(value->kind==E::Scalar) {
        if(value->name=="__cspark_native_grouping") {
            auto grouping=d::make_uniq<d::OperatorExpression>(d::ExpressionType::GROUPING_FUNCTION,std::move(args));
            return d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(grouping));
        }
        if(value->name=="count_star" || value->name=="count" || value->name=="sum" || value->name=="min" || value->name=="max" || value->name=="avg")
            return d::make_uniq<d::FunctionExpression>(d::Identifier(value->name),std::move(args));
        const auto contract=native_scalar_contract(value->name,args.size());
        if(contract.family==ScalarFamily::BooleanNot)
            return d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_NOT,std::move(args));
        if(contract.family==ScalarFamily::Membership)
            return d::make_uniq<d::OperatorExpression>(value->name=="in"?d::ExpressionType::COMPARE_IN:d::ExpressionType::COMPARE_NOT_IN,std::move(args));
        if(contract.family==ScalarFamily::NullSafeEquality)
            return d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_DISTINCT_FROM,std::move(args[0]),std::move(args[1]));
        if(contract.family==ScalarFamily::TextPredicate && args.size()==2)
            args.push_back(d::ConstantExpression::FromValue(d::Value("\\")));
        if(contract.family==ScalarFamily::TextConcatWs && args.size()==1)
            args.push_back(d::ConstantExpression::FromValue(d::Value(d::LogicalType::VARCHAR)));
        if(contract.family==ScalarFamily::TextPad && args.size()==2)
            args.push_back(d::ConstantExpression::FromValue(d::Value(" ")));
        // The public PG alias has one value; DuckDB round_even requires an
        // explicit INTEGER precision even for rounding to a whole number.
        if(value->name=="round_even")
            args.push_back(d::ConstantExpression::FromValue(d::Value::INTEGER(0)));
        // Native case conversion uses DuckDB Unicode semantics; the legacy
        // contract's translate name belongs to its ASCII compatibility adapter.
        const auto name=contract.family==ScalarFamily::TextCase?value->name:contract.native_name;
        auto result=d::make_uniq<d::FunctionExpression>(d::Identifier(name),std::move(args));
        if(binder_types) {
            // These public aliases retain their established INTEGER result ABI;
            // polymorphic value functions use their actual native return type.
            if(contract.family==ScalarFamily::TextMeasure || contract.family==ScalarFamily::TextPosition)
                return d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(result));
            return result;
        }
        if(value->type.kind==TypeKind::Decimal)return result;
        return d::make_uniq<d::CastExpression>(value_type(value->type),std::move(result));
    }
    if(value->kind==E::Cast) {
        require(args.size()==1,"native cast arity");
        if (value->name == "__cspark_bigint_to_text") {
            require(value->type == DataType{TypeKind::Varchar}, "native BIGINT to TEXT result type");
            const d::Identifier name("__cspark_bigint_to_text");
            auto function = d::make_uniq<d::FunctionExpression>(name, std::move(args));
            function->SetQualifiedName(d::QualifiedName("system", "main", name));
            return function;
        }
        const auto type=native_source_definition({1,"cast",{{1,"v",value->type,true}}}).types[0];
        return d::make_uniq<d::CastExpression>(type,std::move(args[0]));
    }
    if(value->kind==E::And || value->kind==E::Or)
        return d::make_uniq<d::ConjunctionExpression>(value->kind==E::And?d::ExpressionType::CONJUNCTION_AND:d::ExpressionType::CONJUNCTION_OR,std::move(args));
    if(value->kind==E::IsNull || value->kind==E::IsNotNull) {
        require(args.size()==1,"native null-test arity");
        return d::make_uniq<d::OperatorExpression>(value->kind==E::IsNull?d::ExpressionType::OPERATOR_IS_NULL:d::ExpressionType::OPERATOR_IS_NOT_NULL,std::move(args));
    }
    if(value->kind==E::Compare) {
        require(args.size()==2,"native comparison arity");d::ExpressionType type;
        if(value->name=="=")type=d::ExpressionType::COMPARE_EQUAL;
        else if(value->name=="<>" || value->name=="!=")type=d::ExpressionType::COMPARE_NOTEQUAL;
        else if(value->name=="<")type=d::ExpressionType::COMPARE_LESSTHAN;
        else if(value->name==">")type=d::ExpressionType::COMPARE_GREATERTHAN;
        else if(value->name=="<=")type=d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if(value->name==">=")type=d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        else throw std::invalid_argument("unsupported native comparison");
        return d::make_uniq<d::ComparisonExpression>(type,std::move(args[0]),std::move(args[1]));
    }
    throw std::invalid_argument("unsupported native Query expression kind="+std::to_string(unsigned(value->kind))+" name="+value->name);
}
void modifiers(d::QueryNode &node,const std::vector<NativeQueryOrder> &orders,bool slice,
    const std::optional<uint64_t> &limit,uint64_t offset,bool unqualified=false,const std::vector<NativeQueryWindow> *windows=nullptr,const std::vector<NativeQueryAggregate> *aggregates=nullptr,bool binder_types=false,const NativeExpressionScope *scope=nullptr) {
    if(!orders.empty()) {
        auto order=d::make_uniq<d::OrderModifier>();
        for(const auto &key:orders) {
            auto value=expression(key.expression,unqualified,windows,aggregates,binder_types,scope);
            if(value->GetExpressionClass()==d::ExpressionClass::CONSTANT)
                value=d::make_uniq<d::CastExpression>(value_type(key.expression->type),std::move(value));
            order->orders.emplace_back(key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,std::move(value));
        }
        node.modifiers.push_back(std::move(order));
    }
    if(slice) {
        auto bound=d::make_uniq<d::LimitModifier>();
        if(limit)bound->limit=d::ConstantExpression::FromValue(d::Value::UBIGINT(*limit));
        bound->offset=d::ConstantExpression::FromValue(d::Value::UBIGINT(offset));
        node.modifiers.push_back(std::move(bound));
    }
}
// Rank peers over an already formed row domain. ORDER expressions are hidden
// columns computed by the owning scope once, never reconstructed from SQL.
d::unique_ptr<d::QueryNode> ties_rows(d::unique_ptr<d::QueryNode> keyed,const std::vector<std::string> &columns,
    const std::vector<std::string> &keys,const std::vector<NativeQueryOrder> &orders,uint64_t offset,uint64_t count,const std::string &prefix) {
    const auto layer=[](d::unique_ptr<d::QueryNode> child,const std::string &alias){auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(child);auto result=d::make_uniq<d::SelectNode>();result->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(alias));return result;};
    const auto pass=[](d::SelectNode &node,const std::vector<std::string> &names,const std::string &alias){for(const auto &name:names){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(name),d::Identifier(alias));value->SetAlias(d::Identifier(name));node.select_list.push_back(std::move(value));}};
    const auto input=prefix+"_input",ranked_alias=prefix+"_ranked";auto number=prefix+"_number",peer=prefix+"_peer";
    auto names=columns;names.insert(names.end(),keys.begin(),keys.end());while(std::find(names.begin(),names.end(),number)!=names.end())number+="_";while(peer==number || std::find(names.begin(),names.end(),peer)!=names.end())peer+="_";auto ranked=layer(std::move(keyed),input);pass(*ranked,names,input);
    for(const auto &definition:std::vector<std::pair<std::string,std::string>>{{"row_number",number},{"rank",peer}}){
        auto window=d::make_uniq<d::WindowExpression>("","",definition.first);window->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;window->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;
        for(size_t i=0;i<keys.size();++i)window->OrderByMutable().emplace_back(orders[i].descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,orders[i].nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,d::make_uniq<d::ColumnRefExpression>(d::Identifier(keys[i]),d::Identifier(input)));
        window->SetAlias(d::Identifier(definition.second));ranked->select_list.push_back(std::move(window));
    }
    auto filtered=layer(std::move(ranked),ranked_alias);pass(*filtered,names,ranked_alias);
    auto beyond=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_GREATERTHAN,d::make_uniq<d::ColumnRefExpression>(d::Identifier(number),d::Identifier(ranked_alias)),d::ConstantExpression::FromValue(d::Value::BIGINT(int64_t(offset))));
    d::vector<d::unique_ptr<d::ParsedExpression>> difference;difference.push_back(d::make_uniq<d::ColumnRefExpression>(d::Identifier(peer),d::Identifier(ranked_alias)));difference.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(int64_t(offset))));
    // rank>=1 and offset<=INT64_MAX: subtraction cannot overflow, unlike
    // computing offset+count when both bounds approach INT64_MAX.
    auto endpoint=d::make_uniq<d::ComparisonExpression>(d::ExpressionType::COMPARE_LESSTHANOREQUALTO,d::make_uniq<d::FunctionExpression>(d::Identifier("-"),std::move(difference),nullptr,nullptr,false,true),d::ConstantExpression::FromValue(d::Value::BIGINT(int64_t(count))));
    filtered->where_clause=d::make_uniq<d::ConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,std::move(beyond),std::move(endpoint));return std::move(filtered);
}
void ties_order(d::QueryNode &node,const std::vector<std::string> &keys,const std::vector<NativeQueryOrder> &orders,const std::string &alias) {
    auto order=d::make_uniq<d::OrderModifier>();for(size_t i=0;i<keys.size();++i)order->orders.emplace_back(orders[i].descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,orders[i].nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,d::make_uniq<d::ColumnRefExpression>(d::Identifier(keys[i]),d::Identifier(alias)));node.modifiers.push_back(std::move(order));
}
// Native TABLE binding preserves the actual seed as the in-out child instead
// of decorrelating lateral arguments through a duplicate-eliminating Join.
d::unique_ptr<d::LogicalOperator> bind_streaming_series(d::ClientContext &context,d::TableFunctionBindInput &input,
    d::TableIndex bind_index,d::vector<d::Identifier> &names) {
    require(input.input_plan && *input.input_plan && input.binder && input.inputs.size()==2,"native generator TABLE input");
    auto seed=std::move(*input.input_plan);seed->ResolveOperatorTypes();
    require(seed->types.size()>=3 && input.input_table_names.size()==seed->types.size(),"native generator seed signature");
    for(size_t i=0;i<3;++i)require(seed->types[i]==d::LogicalType::BIGINT,"native generator seed argument type");
    const bool ordinal=input.inputs[1].GetValue<bool>();
    auto &entry=d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(context,"system","main","generate_series");
    auto function=entry.functions.GetFunctionByArguments(context,d::vector<d::LogicalType>(3,d::LogicalType::BIGINT));
    require(function->in_out_function && function->init_local,"native generator builtin streaming factory");
    const auto index=input.binder->GenerateTableIndex();
    auto get=d::make_uniq<d::LogicalGet>(index,d::BoundTableFunction(function),nullptr,
        d::vector<d::LogicalType>(ordinal?2:1,d::LogicalType::BIGINT),d::vector<d::Identifier>{"value"});
    get->AddColumnId(0);if(ordinal){get->names.emplace_back("ordinality");get->AddColumnId(1);get->ordinality_idx=1;}
    get->input_table_types=d::vector<d::LogicalType>(3,d::LogicalType::BIGINT);
    d::vector<d::unique_ptr<d::Expression>> output;const auto bindings=seed->GetColumnBindings();
    for(size_t i=3;i<seed->types.size();++i){get->projected_input.push_back(i);output.push_back(d::make_uniq<d::BoundColumnRefExpression>(seed->types[i],bindings[i]));names.push_back(input.input_table_names[i]);}
    output.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(index,d::ProjectionIndex(0))));names.emplace_back("__cspark_series_value");
    if(ordinal){output.push_back(d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,d::ColumnBinding(index,d::ProjectionIndex(1))));names.emplace_back("__cspark_series_ordinal");}
    get->children.push_back(std::move(seed));auto projection=d::make_uniq<d::LogicalProjection>(bind_index,std::move(output));projection->children.push_back(std::move(get));return std::move(projection);
}
void register_streaming_series(d::Connection &connection) {
    connection.context->RunFunctionInTransaction([&]{
        d::TableFunction function(d::Identifier("__cspark_internal_series"),{d::LogicalType::TABLE,d::LogicalType::BOOLEAN},nullptr,nullptr);
        function.bind_operator=bind_streaming_series;
        d::CreateTableFunctionInfo info(std::move(function));info.on_conflict=d::OnCreateConflict::IGNORE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
        auto &entry=d::Catalog::GetEntry<d::TableFunctionCatalogEntry>(*connection.context,"system","main","__cspark_internal_series");
        auto actual=entry.functions.GetFunctionByArguments(*connection.context,{d::LogicalType::TABLE,d::LogicalType::BOOLEAN});
        require(actual->bind_operator==bind_streaming_series,"native generator private factory identity");
    });
}
// Keep arguments in a real relational TABLE seed. The private Binder factory
// produces only official kernel nodes and never constructs a scalar LIST or
// RangeFunctionBindData (which estimates cardinality eagerly).
d::unique_ptr<d::QueryNode> streaming_series(d::Connection &connection,d::unique_ptr<d::QueryNode> input,const std::vector<std::string> &columns,
    const NativeQueryGenerator &generator,const std::string &input_alias,const std::string &prefix,
    const std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> &argument) {
    // Apply the shared signed-row admission without constructing a saved plan.
    // The fixed argument grammar has no sources or volatile operations. Let
    // the kernel bind/fold it; NULL and zero step remain native demand rules.
    connection.context->RunFunctionInTransaction([&]{
        auto node=d::make_uniq<d::SelectNode>();node->from_table=d::make_uniq<d::EmptyTableRef>();
        for(const auto &value:{generator.start,generator.end,generator.step})node->select_list.push_back(d::make_uniq<d::CastExpression>(d::LogicalType::BIGINT,argument(value)));
        auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(node);
        d::Planner planner(*connection.context);planner.CreatePlan(std::move(statement));
        require(planner.plan && planner.plan->type==d::LogicalOperatorType::LOGICAL_PROJECTION,"native generator argument binding");
        std::vector<Expression> arguments;
        for(const auto &bound:planner.plan->expressions){
            d::Value value;
            // An evaluation error is not a cardinality proof: leave the actual
            // expression and its demand/error behavior to the native consumer.
            if(!d::ExpressionExecutor::TryEvaluateScalar(*connection.context,*bound,value))return;
            arguments.push_back(value.IsNull()?null_expression():integer_expression(value.GetValue<int64_t>()));
        }
        (void)integer_series_cardinality(arguments);
    });
    auto input_statement=d::make_uniq<d::SelectStatement>();input_statement->node=std::move(input);
    auto seed=d::make_uniq<d::SelectNode>();seed->from_table=d::make_uniq<d::SubqueryRef>(std::move(input_statement),d::Identifier(input_alias));
    for(const auto &name:columns){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(name),d::Identifier(input_alias));value->SetAlias(d::Identifier(name));seed->select_list.push_back(std::move(value));}
    const std::vector<std::string> names={prefix+"_start",prefix+"_end",prefix+"_step"};size_t index=0;
    for(const auto &value:{generator.start,generator.end,generator.step}){auto expression=d::make_uniq<d::CastExpression>(d::LogicalType::BIGINT,argument(value));expression->SetAlias(d::Identifier(names[index++]));seed->select_list.push_back(std::move(expression));}
    // TABLE input columns are arguments first, followed by the passthrough
    // payload. The factory consumes the first three and projects the rest.
    std::rotate(seed->select_list.begin(),seed->select_list.begin()+columns.size(),seed->select_list.end());
    register_streaming_series(connection);
    auto seed_statement=d::make_uniq<d::SelectStatement>();seed_statement->node=std::move(seed);
    auto table=d::make_uniq<d::TableFunctionRef>();d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
    auto table_argument=d::make_uniq<d::SubqueryExpression>();table_argument->SubqueryMutable()=std::move(seed_statement);arguments.push_back(std::move(table_argument));
    arguments.push_back(d::ConstantExpression::FromValue(d::Value::BOOLEAN(generator.ordinality)));
    table->function=d::make_uniq<d::FunctionExpression>(d::Identifier("__cspark_internal_series"),std::move(arguments));
    const auto series_alias=prefix+"_rows";table->alias=d::Identifier(series_alias);
    auto output=d::make_uniq<d::SelectNode>();output->from_table=std::move(table);
    for(const auto &name:columns){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(name),d::Identifier(series_alias));value->SetAlias(d::Identifier(name));output->select_list.push_back(std::move(value));}
    d::unique_ptr<d::ParsedExpression> value=d::make_uniq<d::ColumnRefExpression>(d::Identifier("__cspark_series_value"),d::Identifier(series_alias));
    if(generator.type.kind==TypeKind::Integer)value=d::make_uniq<d::CastExpression>(d::LogicalType::INTEGER,std::move(value));value->SetAlias(d::Identifier("__cspark_series_value"));output->select_list.push_back(std::move(value));
    if(generator.ordinality){auto ordinal=d::make_uniq<d::ColumnRefExpression>(d::Identifier("__cspark_series_ordinal"),d::Identifier(series_alias));ordinal->SetAlias(d::Identifier("__cspark_series_ordinal"));output->select_list.push_back(std::move(ordinal));}
    return std::move(output);
}
// Compile-local identity only. Observer wrappers carry type observations and
// do not change the value used as a group key or hidden owner column.
std::string owner_value_key(const Expression &value) {
    const auto semantic=native_transparent_analysis_expression(value);if(!semantic)return "null";
    std::ostringstream out;out<<unsigned(semantic->kind)<<':'<<unsigned(semantic->type.kind)<<':'<<semantic->type.precision<<':'<<semantic->type.scale<<':'<<semantic->relation_id<<':'<<semantic->column_id<<':'<<semantic->integer<<':'<<std::quoted(semantic->name)<<':'<<std::quoted(semantic->qualifier)<<'[';
    for(const auto &child:semantic->children)out<<owner_value_key(child)<<';';out<<']';return out.str();
}
constexpr const char *public_sum_result_name = "__cspark_public_sum_result";
d::unique_ptr<d::FunctionData> bind_public_sum_result(d::BindScalarFunctionInput &input) {
    const auto &type = input.GetArguments().front()->GetReturnType();
    input.GetBoundFunction().SetReturnType(
        type == d::LogicalType::HUGEINT ? d::LogicalType::DECIMAL(38, 0) : type);
    return nullptr;
}
d::unique_ptr<d::Expression> lower_public_sum_result(d::FunctionBindExpressionInput &input) {
    auto value = std::move(input.children.front());
    if (value->GetReturnType() == d::LogicalType::HUGEINT)
        return d::BoundCastExpression::AddCastToType(input.context, std::move(value), d::LogicalType::DECIMAL(38, 0));
    return value;
}

// A bare public integer SUM uses a checked result conversion at the owning
// SELECT boundary. Preserve the native aggregate in HAVING and in enclosing
// expressions, where converting it sooner could change arithmetic or errors.
d::unique_ptr<d::ParsedExpression> bind_public_sum_projection(
    const Expression &value, const NativeQueryBlock &block,
    const std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)> &bind) {
    const auto expression = native_transparent_analysis_expression(value);
    if (!expression || expression->kind != ExpressionKind::Scalar) return bind(value);
    const auto integer_sum = [](const auto &call) {
        if (call.function != "sum" || call.arguments.size() != 1 ||
            !(call.type == DataType{TypeKind::Decimal, 38, 0})) return false;
        const auto kind = call.arguments.front()->type.kind;
        return kind == TypeKind::SmallInt || kind == TypeKind::Integer || kind == TypeKind::BigInt;
    };
    if (expression->name == "__cspark_native_aggregate") {
        if (!integer_sum(block.aggregates.at(expression->integer - 1))) return bind(value);
    } else if (expression->name == "__cspark_native_window") {
        if (!integer_sum(block.windows.at(expression->integer - 1))) return bind(value);
    } else {
        return bind(value);
    }

    // The same observed SUM expression can also occur in HAVING or a
    // larger expression. Keep its observer below the SELECT result cast
    // so a shared observation identity always sees the native SUM type.
    d::vector<d::unique_ptr<d::ParsedExpression>> args;
    args.push_back(bind(value));
    auto result = d::make_uniq<d::FunctionExpression>(d::Identifier(public_sum_result_name), std::move(args));
    result->SetQualifiedName(d::QualifiedName("system", "main", d::Identifier(public_sum_result_name)));
    return result;
}

d::unique_ptr<d::QueryNode> composition_query(d::Connection &connection,const NativeQuery &query) {
    std::set<uint32_t> reachable;
    std::function<void(uint32_t)> visit=[&](uint32_t id) {
        if(!reachable.insert(id).second)return;
        const auto &block=query.native_blocks.at(id-1);
        if(block.left)visit(block.left);if(block.right)visit(block.right);
        for(const auto &input:block.inputs)if(input.query)visit(input.query);
        for(const auto &subquery:block.subqueries)visit(subquery.query);
    };visit(query.native_root);
    std::function<d::unique_ptr<d::QueryNode>(uint32_t)> build;
    size_t expanded=0,depth=0;
    using ColumnResolver=std::function<d::unique_ptr<d::ParsedExpression>(const Expression &)>;
    std::vector<std::pair<uint32_t,ColumnResolver>> lexical_columns;
    auto cte_name=[](uint32_t id){return "__cspark_cte_"+std::to_string(id);};
    build=[&](uint32_t id)->d::unique_ptr<d::QueryNode> {
        require(++expanded<=100000 && ++depth<=64,"native composition expansion limit");
        struct DepthGuard {size_t &value;~DepthGuard(){--value;}} guard{depth};
        const auto &block=query.native_blocks.at(id-1);
        const auto alias=[](uint32_t block,uint32_t input){return "__cspark_scope_"+std::to_string(block)+"_"+std::to_string(input);};
        const bool positive_ties=block.with_ties && block.limit && *block.limit>0;
        const bool staged=block.kind==NativeQueryKind::Select && (block.project_set || (positive_ties && !block.distinct) || std::any_of(block.subqueries.begin(),block.subqueries.end(),[&](const auto &subquery){return subquery.test && !native_direct_quantified_test(subquery.test,query.native_blocks.at(subquery.query-1).output_schema.size()) && native_contains_owner_computation(subquery.test);}));
        struct OwnerValue {Expression value;std::string name;};
        std::vector<OwnerValue> base_values,window_values;
        std::map<std::string,size_t> base_slots,window_slots,group_slots;
        for(size_t group=0;group<block.groups.size();++group)group_slots.emplace(owner_value_key(block.groups[group]),group);
        unsigned phase=0;std::string phase_alias,raw_input_alias;
        std::map<std::pair<uint32_t,uint32_t>,std::string> raw_input_columns;bool series_available=false;
        const bool after_order=block.project_set && block.project_set->phase==NativeQueryProjectSetPhase::AfterOrder;
        bool ties_applied=false,distinct_on_done=after_order;std::vector<std::string> tie_keys;std::string ties_alias;
        const auto carried=[&](const Expression &value)->d::unique_ptr<d::ParsedExpression>{
            if(!staged || !phase || (value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_analysis_expression"))return nullptr;
            const auto key=owner_value_key(value);
            auto base=base_slots.find(key);if(base!=base_slots.end())return d::make_uniq<d::ColumnRefExpression>(d::Identifier(base_values[base->second].name),d::Identifier(phase_alias));
            auto window=window_slots.find(key);if(phase>=2 && window!=window_slots.end())return d::make_uniq<d::ColumnRefExpression>(d::Identifier(window_values[window->second].name),d::Identifier(phase_alias));
            return nullptr;
        };
        ColumnResolver current_column=[&](const Expression &column)->d::unique_ptr<d::ParsedExpression>{
            if(auto value=carried(column))return value;
            if(!raw_input_alias.empty())return d::make_uniq<d::ColumnRefExpression>(d::Identifier(raw_input_columns.at({column->relation_id,column->column_id})),d::Identifier(raw_input_alias));
            return d::make_uniq<d::ColumnRefExpression>(d::Identifier(column->name),d::Identifier(alias(id,column->relation_id)));
        };
        lexical_columns.emplace_back(id,[&](const Expression &column){return current_column(column);});
        struct ScopeGuard {decltype(lexical_columns) &scopes;~ScopeGuard(){scopes.pop_back();}} scope_guard{lexical_columns};
        NativeExpressionScope scope;
        scope.special=[&](const Expression &value)->d::unique_ptr<d::ParsedExpression> {
            if(query.native_query_version<20)return nullptr;
            if(auto hidden=carried(value))return hidden;
            const auto column=[&](const Expression &column,uint32_t owner)->d::unique_ptr<d::ParsedExpression>{
                for(auto entry=lexical_columns.rbegin();entry!=lexical_columns.rend();++entry)if(entry->first==owner)return entry->second(column);
                return d::make_uniq<d::ColumnRefExpression>(d::Identifier(column->name),d::Identifier(alias(owner,column->relation_id)));
            };
            if(value->kind==ExpressionKind::Column)return current_column(value);
            if(value->kind!=ExpressionKind::Scalar)return nullptr;
            if(value->name=="__cspark_native_series_value"){
                require(block.project_set.has_value(),"native series output outside ProjectSet");
                require((!phase && !raw_input_alias.empty()) || (phase && series_available),"native series value consumed before its expansion phase");
                return d::make_uniq<d::ColumnRefExpression>(d::Identifier("__cspark_series_value"),d::Identifier(phase?phase_alias:raw_input_alias));
            }
            if(value->name=="__cspark_native_outer_ref") {
                auto owner=id;for(int64_t level=0;level<value->integer;++level)owner=query.native_blocks.at(owner-1).parent;
                return column(value->children.at(0),owner);
            }
            if(value->name!="__cspark_native_subquery")return nullptr;
            const auto &subquery=block.subqueries.at(value->integer-1);
            auto statement=d::make_uniq<d::SelectStatement>();statement->node=build(subquery.query);
            auto result=d::make_uniq<d::SubqueryExpression>();
            const bool quantified=subquery.kind==NativeQuerySubqueryKind::Any || subquery.kind==NativeQuerySubqueryKind::All;
            const auto direct=quantified?native_direct_quantified_predicate(subquery.test,query.native_blocks.at(subquery.query-1).output_schema.size()):Expression{};
            if(direct) {
                if(direct->children[1]!=native_transparent_analysis_expression(direct->children[1])) {
                    // Observe the real RHS output before ANY's comparison
                    // coercion, without moving the owner's left operand.
                    const auto rhs_alias="__cspark_observed_rhs_"+std::to_string(id)+"_"+std::to_string(value->integer);
                    const auto &field=query.native_blocks.at(subquery.query-1).output_schema[0];
                    auto wrapper=d::make_uniq<d::SelectNode>();
                    wrapper->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(rhs_alias));
                    NativeExpressionScope rhs_scope;
                    rhs_scope.special=[&](const Expression &operand)->d::unique_ptr<d::ParsedExpression>{
                        if(operand->kind==ExpressionKind::Scalar && operand->name=="__cspark_native_subquery_column")
                            return d::make_uniq<d::ColumnRefExpression>(d::Identifier(field.name),d::Identifier(rhs_alias));
                        return nullptr;
                    };
                    auto observed=expression(direct->children[1],false,nullptr,nullptr,true,&rhs_scope);
                    observed->SetAlias(d::Identifier(field.name));wrapper->select_list.push_back(std::move(observed));
                    statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(wrapper);
                }
                result->GetSubqueryTypeMutable()=d::SubqueryType::ANY;
                result->GetChildMutable()=expression(direct->children[0],false,&block.windows,&block.aggregates,true,&scope);
                auto comparison=d::OperatorToExpressionType(direct->name);
                if(subquery.kind==NativeQuerySubqueryKind::All)comparison=d::NegateComparisonExpression(comparison);
                result->GetComparisonTypeMutable()=comparison;
            } else if(quantified) {
                const auto rhs_alias="__cspark_quantified_"+std::to_string(id)+"_"+std::to_string(value->integer);
                auto wrapper=d::make_uniq<d::SelectNode>();
                wrapper->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(rhs_alias));
                const auto &rhs_schema=query.native_blocks.at(subquery.query-1).output_schema;
                NativeExpressionScope predicate_scope;
                predicate_scope.special=[&](const Expression &operand)->d::unique_ptr<d::ParsedExpression>{
                    if(operand->kind==ExpressionKind::Scalar && operand->name=="__cspark_native_subquery_column")
                        return d::make_uniq<d::ColumnRefExpression>(d::Identifier(rhs_schema.at(operand->integer-1).name),d::Identifier(rhs_alias));
                    return scope.special(operand);
                };
                wrapper->select_list.push_back(expression(subquery.test,false,&block.windows,&block.aggregates,true,&predicate_scope));
                statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(wrapper);
                result->GetSubqueryTypeMutable()=d::SubqueryType::ANY;
                result->GetChildMutable()=d::ConstantExpression::FromValue(d::Value::BOOLEAN(true));
                // DuckDB's ALL transformer negates the comparison and wraps
                // ANY in NOT. For a Boolean row predicate this is TRUE <> p.
                result->GetComparisonTypeMutable()=subquery.kind==NativeQuerySubqueryKind::All?d::ExpressionType::COMPARE_NOTEQUAL:d::ExpressionType::COMPARE_EQUAL;
            } else result->GetSubqueryTypeMutable()=subquery.kind==NativeQuerySubqueryKind::Scalar?d::SubqueryType::SCALAR:d::SubqueryType::EXISTS;
            result->SubqueryMutable()=std::move(statement);
            d::unique_ptr<d::ParsedExpression> output=std::move(result);
            if(subquery.kind==NativeQuerySubqueryKind::All)
                output=d::make_uniq<d::OperatorExpression>(d::ExpressionType::OPERATOR_NOT,std::move(output));
            if(direct) {
                std::vector<int64_t> observers;auto test=subquery.test;
                while(test!=direct){observers.push_back(test->integer);test=test->children.at(0);}
                // A quantified comparison and its row predicate both have
                // native BOOLEAN type. Observe that bound result without
                // moving any aggregate/window out of its original owner.
                for(auto observer=observers.rbegin();observer!=observers.rend();++observer){
                    d::vector<d::unique_ptr<d::ParsedExpression>> arguments;
                    arguments.push_back(d::ConstantExpression::FromValue(d::Value::BIGINT(*observer)));arguments.push_back(std::move(output));
                    output=d::make_uniq<d::FunctionExpression>(d::Identifier("__cspark_observe_type"),std::move(arguments));
                }
            }
            return output;
        };
        d::unique_ptr<d::QueryNode> result;
        if(block.kind!=NativeQueryKind::Select) {
            auto set=d::make_uniq<d::SetOperationNode>();
            switch(block.kind) {
            case NativeQueryKind::UnionAll:case NativeQueryKind::UnionDistinct:set->setop_type=d::SetOperationType::UNION;break;
            case NativeQueryKind::IntersectAll:case NativeQueryKind::IntersectDistinct:set->setop_type=d::SetOperationType::INTERSECT;break;
            case NativeQueryKind::ExceptAll:case NativeQueryKind::ExceptDistinct:set->setop_type=d::SetOperationType::EXCEPT;break;
            default:throw std::invalid_argument("invalid native set operation");
            }
            set->setop_all=block.kind==NativeQueryKind::UnionAll || block.kind==NativeQueryKind::IntersectAll || block.kind==NativeQueryKind::ExceptAll;
            for(auto child:{block.left,block.right}) {
                auto statement=d::make_uniq<d::SelectStatement>();statement->node=build(child);
                auto ref=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier("__set_input"));
                auto cast=d::make_uniq<d::SelectNode>();cast->from_table=std::move(ref);
                const auto &schema=query.native_blocks.at(child-1).output_schema;
                for(size_t i=0;i<block.output_schema.size();++i) {
                    d::unique_ptr<d::ParsedExpression> value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(schema[i].name));
                    if(!query.native_analysis_only)value=d::make_uniq<d::CastExpression>(value_type(block.output_schema[i].type),std::move(value));
                    value->SetAlias(d::Identifier(block.output_schema[i].name));cast->select_list.push_back(std::move(value));
                }
                set->children.push_back(std::move(cast));
            }
            result=std::move(set);
        } else {
            auto select=d::make_uniq<d::SelectNode>();
            d::vector<d::unique_ptr<d::TableRef>> inputs;
            for(size_t i=0;i<block.inputs.size();++i) {
                const auto &input=block.inputs[i];d::unique_ptr<d::TableRef> ref;
                if(input.kind==NativeQueryInputKind::IntegerSeries) {
                    require(input.generator.has_value(),"missing native input generator");
                    auto seed=d::make_uniq<d::SelectNode>();seed->from_table=d::make_uniq<d::EmptyTableRef>();seed->select_list.push_back(d::ConstantExpression::Integer(1));
                    auto statement=d::make_uniq<d::SelectStatement>();statement->node=streaming_series(connection,std::move(seed),{},*input.generator,
                        "__cspark_generator_input_"+std::to_string(id)+"_"+std::to_string(i+1),"__cspark_generator_"+std::to_string(id)+"_"+std::to_string(i+1),
                        [&](const Expression &value){return expression(value,false,&block.windows,&block.aggregates,true,&scope);});
                    ref=d::make_uniq<d::SubqueryRef>(std::move(statement));
                } else if(input.kind==NativeQueryInputKind::Values) {
                    auto values=d::make_uniq<d::ExpressionListRef>();
                    // ExpressionListRef binds its own expected_names; generic
                    // TableRef column aliases are not consulted by this Binder.
                    for(const auto &field:input.schema)values->expected_names.emplace_back(field.name);
                    for(const auto &row:input.rows) {
                        d::vector<d::unique_ptr<d::ParsedExpression>> entries;
                        for(size_t column=0;column<row.size();++column) {
                            auto value=expression(row[column],false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);
                            if(query.native_query_version<21 && std::find(input.infer_numeric_columns.begin(),input.infer_numeric_columns.end(),column)==input.infer_numeric_columns.end())
                                value=d::make_uniq<d::CastExpression>(value_type(input.schema[column].type),std::move(value));
                            entries.push_back(std::move(value));
                        }
                        values->values.push_back(std::move(entries));
                    }
                    ref=std::move(values);
                } else if(input.source)ref=native_query_detail::logical_source(connection,input.source);
                else if(query.native_blocks.at(input.query-1).materialized) {
                    auto table=d::make_uniq<d::BaseTableRef>();table->SetTable(d::Identifier(cte_name(input.query)));ref=std::move(table);
                } else {
                    auto statement=d::make_uniq<d::SelectStatement>();statement->node=build(input.query);
                    ref=d::make_uniq<d::SubqueryRef>(std::move(statement));
                }
                ref->alias=d::Identifier(query.native_query_version>=20?alias(id,i+1):"s"+std::to_string(i+1));
                for(const auto &field:input.schema)ref->column_name_alias.emplace_back(field.name);
                inputs.push_back(std::move(ref));
            }
            std::function<d::unique_ptr<d::TableRef>(uint32_t)> from=[&](uint32_t node_id)->d::unique_ptr<d::TableRef> {
                const auto &entry=block.joins.at(node_id-1);
                if(entry.source)return std::move(inputs.at(entry.source-1));
                auto join=d::make_uniq<d::JoinRef>();
                join->type=entry.kind==NativeJoinKind::Left?d::JoinType::LEFT:entry.kind==NativeJoinKind::Right?d::JoinType::RIGHT:
                    entry.kind==NativeJoinKind::Full?d::JoinType::OUTER:d::JoinType::INNER;
                join->left=from(entry.left);join->right=from(entry.right);join->condition=expression(entry.condition,false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);return std::move(join);
            };
            if(block.inputs.empty())select->from_table=d::make_uniq<d::EmptyTableRef>();
            else if(block.join_root)select->from_table=from(block.join_root);
            else select->from_table=std::move(inputs.at(0));
            if(block.filter)select->where_clause=expression(block.filter,false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);
            if(block.project_set && block.project_set->phase==NativeQueryProjectSetPhase::BeforeGroup){
                std::vector<std::string> columns;
                for(size_t input=0;input<block.inputs.size();++input)for(const auto &field:block.inputs[input].schema){
                    const auto name="__cspark_row_"+std::to_string(input+1)+"_"+std::to_string(field.id);
                    auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(field.name),d::Identifier(alias(id,input+1)));value->SetAlias(d::Identifier(name));select->select_list.push_back(std::move(value));
                    raw_input_columns.emplace(std::make_pair(uint32_t(input+1),field.id),name);columns.push_back(name);
                }
                if(columns.empty()){auto unit=d::ConstantExpression::Integer(1);unit->SetAlias(d::Identifier("__cspark_row_unit"));select->select_list.push_back(std::move(unit));columns.push_back("__cspark_row_unit");}
                auto statement=d::make_uniq<d::SelectStatement>();statement->node=streaming_series(connection,std::move(select),columns,block.project_set->generator,
                    "__cspark_group_seed_"+std::to_string(id),"__cspark_project_"+std::to_string(id),[&](const Expression &value){return expression(value,false,&block.windows,&block.aggregates,true,&scope);});
                raw_input_alias="__cspark_group_rows_"+std::to_string(id);select=d::make_uniq<d::SelectNode>();select->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(raw_input_alias));
            }
            for(const auto &group:block.groups)select->groups.group_expressions.push_back(expression(group,false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope));
            std::map<size_t,size_t> analysis_group_keys;
            if(query.native_analysis_only)for(size_t group_index=0;group_index<block.groups.size();++group_index) {
                const auto &group=block.groups[group_index];
                const auto semantic=native_transparent_analysis_expression(group);
                if(semantic==group)continue;
                // Observation wrappers are identity functions, but DuckDB's
                // correlated-column Binder matches parsed grouping expressions.
                // Register the identical unwrapped key in this non-executed
                // Describe plan so correlation can bind the original column.
                analysis_group_keys.emplace(group_index,select->groups.group_expressions.size());
                select->groups.group_expressions.push_back(expression(semantic,false,&block.windows,&block.aggregates,true,&scope));
            }
            for(const auto &indices:block.grouping_sets) {
                d::GroupingSet grouping_set;
                for(auto index:indices) {
                    grouping_set.insert(d::ProjectionIndex(index));
                    const auto key=analysis_group_keys.find(index);
                    if(key!=analysis_group_keys.end())grouping_set.insert(d::ProjectionIndex(key->second));
                }
                select->groups.grouping_sets.push_back(std::move(grouping_set));
            }
            if(staged) {
                // Native HAVING itself establishes a global aggregate domain
                // even without a projected aggregate. Preserve that Binder
                // signal while its real predicate runs before the window layer.
                if(block.having)select->having=d::ConstantExpression::FromValue(d::Value::BOOLEAN(true));
                const auto add_base=[&](const Expression &value){const auto key=owner_value_key(value);if(base_slots.emplace(key,base_values.size()).second)base_values.push_back({value,"__cspark_owner_value_"+std::to_string(base_values.size()+1)});};
                std::set<uint32_t> scanned_blocks;
                std::function<void(const Expression &,uint32_t)> collect;
                std::function<void(uint32_t)> collect_block;
                const auto collect_window=[&](const NativeQueryWindow &window,uint32_t owner){
                    for(const auto &argument:window.arguments)collect(argument,owner);collect(window.filter,owner);
                    for(const auto &key:window.partitions)collect(key,owner);for(const auto &order:window.order)collect(order.expression,owner);
                    collect(window.start_expression,owner);collect(window.end_expression,owner);
                    std::function<void(const CalendarOffset &)> calendar=[&](const auto &offset){if(offset.factor)collect(*offset.factor,owner);for(const auto &child:offset.arguments)calendar(child);};
                    if(window.start_calendar)calendar(*window.start_calendar);if(window.end_calendar)calendar(*window.end_calendar);
                };
                collect=[&](const Expression &value,uint32_t owner){
                    if(!value)return;
                    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_analysis_expression"){collect(value->children[0],owner);return;}
                    const auto &definition=query.native_blocks.at(owner-1);
                    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_outer_ref") {
                        auto ancestor=owner;for(int64_t level=0;level<value->integer;++level)ancestor=query.native_blocks.at(ancestor-1).parent;
                        if(ancestor==id)collect(value->children[0],id);return;
                    }
                    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery_column")return;
                    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_subquery"){
                        const auto &subquery=definition.subqueries.at(value->integer-1);collect(subquery.test,owner);collect_block(subquery.query);return;
                    }
                    if(owner==id) {
                        const auto group=group_slots.find(owner_value_key(value));if(group!=group_slots.end()){add_base(block.groups[group->second]);return;}
                        if(value->kind==ExpressionKind::Column || native_owner_aggregate(value)){add_base(value);return;}
                        if(native_owner_window(value)) {
                            const auto key=owner_value_key(value);if(window_slots.emplace(key,window_values.size()).second){window_values.push_back({value,"__cspark_owner_window_"+std::to_string(window_values.size()+1)});collect_window(block.windows.at(value->integer-1),owner);}return;
                        }
                    }
                    if(value->kind==ExpressionKind::Scalar && value->name=="__cspark_native_aggregate"){
                        const auto &aggregate=definition.aggregates.at(value->integer-1);for(const auto &argument:aggregate.arguments)collect(argument,owner);collect(aggregate.filter,owner);return;
                    }
                    if(native_owner_window(value)){collect_window(definition.windows.at(value->integer-1),owner);return;}
                    for(const auto &child:value->children)collect(child,owner);
                };
                collect_block=[&](uint32_t owner){
                    if(!scanned_blocks.insert(owner).second)return;const auto &definition=query.native_blocks.at(owner-1);
                    if(definition.left)collect_block(definition.left);if(definition.right)collect_block(definition.right);
                    for(const auto &input:definition.inputs){if(input.query)collect_block(input.query);for(const auto &row:input.rows)for(const auto &cell:row)collect(cell,owner);}
                    for(const auto &join:definition.joins)collect(join.condition,owner);collect(definition.filter,owner);collect(definition.having,owner);
                    for(const auto &group:definition.groups)collect(group,owner);for(const auto &output:definition.projections)collect(output.expression,owner);
                    for(const auto &order:definition.order)collect(order.expression,owner);for(const auto &key:definition.distinct_on)collect(key,owner);
                };
                collect(block.having,id);for(const auto &output:block.projections)collect(output.expression,id);
                for(const auto &order:block.order)collect(order.expression,id);for(const auto &key:block.distinct_on)collect(key,id);
                // Only values that SQL already computes at these phases are
                // materialized. CASE, CAST and other scalar consumers stay late.
                for(const auto &value:base_values){auto bound=expression(value.value,false,&block.windows,&block.aggregates,true,&scope);bound->SetAlias(d::Identifier(value.name));select->select_list.push_back(std::move(bound));}
                if(base_values.empty()){auto unit=d::ConstantExpression::Integer(1);unit->SetAlias(d::Identifier("__cspark_owner_unit"));select->select_list.push_back(std::move(unit));}
                d::unique_ptr<d::QueryNode> pipeline=std::move(select);
                const auto layer=[&](d::unique_ptr<d::QueryNode> child,const std::string &name){auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(child);auto result=d::make_uniq<d::SelectNode>();result->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(name));return result;};
                const auto pass_base=[&](d::SelectNode &node){
                    if(base_values.empty()){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier("__cspark_owner_unit"),d::Identifier(phase_alias));value->SetAlias(d::Identifier("__cspark_owner_unit"));node.select_list.push_back(std::move(value));}
                    for(const auto &slot:base_values){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(slot.name),d::Identifier(phase_alias));value->SetAlias(d::Identifier(slot.name));node.select_list.push_back(std::move(value));}
                    if(series_available){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier("__cspark_series_value"),d::Identifier(phase_alias));value->SetAlias(d::Identifier("__cspark_series_value"));node.select_list.push_back(std::move(value));}
                };
                const auto expand=[&](bool windows){
                    std::vector<std::string> names;if(base_values.empty())names.push_back("__cspark_owner_unit");for(const auto &slot:base_values)names.push_back(slot.name);
                    if(windows)for(const auto &slot:window_values)names.push_back(slot.name);
                    phase_alias="__cspark_project_seed_"+std::to_string(id);
                    pipeline=streaming_series(connection,std::move(pipeline),names,block.project_set->generator,phase_alias,"__cspark_project_"+std::to_string(id),[&](const Expression &value){return expression(value,false,&block.windows,&block.aggregates,true,&scope);});
                    series_available=true;
                };
                phase=1;
                if(block.having){phase_alias="__cspark_having_"+std::to_string(id);auto having=layer(std::move(pipeline),phase_alias);pass_base(*having);having->where_clause=expression(block.having,false,&block.windows,&block.aggregates,true,&scope);pipeline=std::move(having);}
                if(block.project_set && block.project_set->phase==NativeQueryProjectSetPhase::BeforeWindow)expand(false);
                if(!window_values.empty()) {
                    phase_alias="__cspark_window_input_"+std::to_string(id);auto windows=layer(std::move(pipeline),phase_alias);pass_base(*windows);
                    for(const auto &slot:window_values){auto value=expression(slot.value,false,&block.windows,&block.aggregates,true,&scope);value->SetAlias(d::Identifier(slot.name));windows->select_list.push_back(std::move(value));}
                    pipeline=std::move(windows);
                }
                phase=2;
                if(after_order){
                    phase_alias="__cspark_order_seed_"+std::to_string(id);auto ordered=layer(std::move(pipeline),phase_alias);pass_base(*ordered);
                    for(const auto &slot:window_values){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(slot.name),d::Identifier(phase_alias));value->SetAlias(d::Identifier(slot.name));ordered->select_list.push_back(std::move(value));}
                    if(!block.distinct_on.empty()){
                        auto distinct=d::make_uniq<d::DistinctModifier>();for(const auto &key:block.distinct_on){auto value=expression(key,false,&block.windows,&block.aggregates,true,&scope);if(key->kind==ExpressionKind::Integer)value=d::make_uniq<d::CastExpression>(value_type(key->type),std::move(value));distinct->distinct_on_targets.push_back(std::move(value));}ordered->modifiers.push_back(std::move(distinct));
                    }
                    modifiers(*ordered,block.order,false,{},0,false,&block.windows,&block.aggregates,true,&scope);pipeline=std::move(ordered);
                }
                if(block.project_set && (block.project_set->phase==NativeQueryProjectSetPhase::AfterWindow || after_order))expand(true);
                if(positive_ties && !block.distinct){
                    phase_alias="__cspark_ties_seed_"+std::to_string(id);auto keyed=layer(std::move(pipeline),phase_alias);pass_base(*keyed);
                    std::vector<std::string> names;if(base_values.empty())names.push_back("__cspark_owner_unit");for(const auto &slot:base_values)names.push_back(slot.name);if(series_available)names.push_back("__cspark_series_value");
                    for(const auto &slot:window_values){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(slot.name),d::Identifier(phase_alias));value->SetAlias(d::Identifier(slot.name));keyed->select_list.push_back(std::move(value));names.push_back(slot.name);}
                    for(size_t key=0;key<block.order.size();++key){const auto name="__cspark_tie_key_"+std::to_string(id)+"_"+std::to_string(key);auto value=expression(block.order[key].expression,false,&block.windows,&block.aggregates,true,&scope);value->SetAlias(d::Identifier(name));keyed->select_list.push_back(std::move(value));tie_keys.push_back(name);}
                    if(!block.distinct_on.empty() && !distinct_on_done){auto distinct=d::make_uniq<d::DistinctModifier>();for(const auto &key:block.distinct_on){auto value=expression(key,false,&block.windows,&block.aggregates,true,&scope);if(key->kind==ExpressionKind::Integer)value=d::make_uniq<d::CastExpression>(value_type(key->type),std::move(value));distinct->distinct_on_targets.push_back(std::move(value));}keyed->modifiers.push_back(std::move(distinct));modifiers(*keyed,block.order,false,{},0,false,&block.windows,&block.aggregates,true,&scope);distinct_on_done=true;}
                    pipeline=ties_rows(std::move(keyed),names,tie_keys,block.order,block.offset,*block.limit,"__cspark_ties_"+std::to_string(id));ties_applied=true;
                }
                phase_alias="__cspark_owner_final_"+std::to_string(id);select=layer(std::move(pipeline),phase_alias);
                if(ties_applied)ties_alias=phase_alias;
            } else if(block.having)select->having=expression(block.having,false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);
            for(size_t i=0;i<block.projections.size();++i) {
                const auto bind = [&](const Expression &projection) {
                    return expression(projection, false, &block.windows, &block.aggregates,
                                      query.native_query_version >= 18, &scope);
                };
                auto value = query.native_query_version >= 18 && !staged &&
                    block.order.empty() && !block.distinct && block.distinct_on.empty()
                    ? bind_public_sum_projection(block.projections[i].expression, block, bind)
                    : bind(block.projections[i].expression);
                value->SetAlias(d::Identifier(block.output_schema[i].name));select->select_list.push_back(std::move(value));
            }
            if(block.distinct)select->AddDistinct();
            if(!block.distinct_on.empty() && !distinct_on_done) {
                auto distinct=d::make_uniq<d::DistinctModifier>();
                for(const auto &key:block.distinct_on) {
                    auto target=expression(key,false,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);
                    // OrderBinder treats bare integer constants as output ordinals.
                    // These owned keys are expressions; keep constant identity with a CAST.
                    if(key->kind==ExpressionKind::Integer)
                        target=d::make_uniq<d::CastExpression>(value_type(key->type),std::move(target));
                    distinct->distinct_on_targets.push_back(std::move(target));
                }
                select->modifiers.push_back(std::move(distinct));
            }
            result=std::move(select);
        }
        if(positive_ties && !ties_applied){
            const auto alias="__cspark_ties_output_"+std::to_string(id);auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(result);auto keyed=d::make_uniq<d::SelectNode>();keyed->from_table=d::make_uniq<d::SubqueryRef>(std::move(statement),d::Identifier(alias));std::vector<std::string> names;
            for(const auto &field:block.output_schema){names.push_back(field.name);auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(field.name),d::Identifier(alias));value->SetAlias(d::Identifier(field.name));keyed->select_list.push_back(std::move(value));}
            for(size_t key=0;key<block.order.size();++key){
                auto name="__cspark_tie_key_"+std::to_string(id)+"_"+std::to_string(key);while(std::find(names.begin(),names.end(),name)!=names.end())name+="_";
                d::unique_ptr<d::ParsedExpression> value;
                if(block.kind==NativeQueryKind::Select){size_t column=0;while(column<block.projections.size() && owner_value_key(block.projections[column].expression)!=owner_value_key(block.order[key].expression))++column;require(column<block.projections.size(),"DISTINCT WITH TIES order must reference an output expression");value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(block.output_schema[column].name),d::Identifier(alias));}
                else value=expression(block.order[key].expression,true,&block.windows,&block.aggregates,true,&scope);
                value->SetAlias(d::Identifier(name));keyed->select_list.push_back(std::move(value));tie_keys.push_back(name);
            }
            auto filtered=ties_rows(std::move(keyed),names,tie_keys,block.order,block.offset,*block.limit,"__cspark_ties_"+std::to_string(id));ties_alias="__cspark_ties_final_"+std::to_string(id);auto source=d::make_uniq<d::SelectStatement>();source->node=std::move(filtered);auto projected=d::make_uniq<d::SelectNode>();projected->from_table=d::make_uniq<d::SubqueryRef>(std::move(source),d::Identifier(ties_alias));for(const auto &name:names){auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(name),d::Identifier(ties_alias));value->SetAlias(d::Identifier(name));projected->select_list.push_back(std::move(value));}result=std::move(projected);ties_applied=true;
        }
        if(ties_applied)ties_order(*result,tie_keys,block.order,ties_alias);
        else modifiers(*result,after_order?std::vector<NativeQueryOrder>{}:block.order,block.has_slice,block.limit,block.offset,block.kind!=NativeQueryKind::Select,&block.windows,&block.aggregates,query.native_query_version>=18,&scope);
        if(query.native_query_version>=20)for(auto cte_id:reachable) {
            const auto &definition=query.native_blocks[cte_id-1];
            if(cte_id==id || !definition.materialized || definition.parent!=id)continue;
            auto cte=d::make_uniq<d::CommonTableExpressionInfo>();cte->query_node=build(cte_id);
            cte->materialized=d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
            result->cte_map.map.insert(d::Identifier(cte_name(cte_id)),std::move(cte));
        }
        return result;
    };
    auto root=build(query.native_root);
    for(auto id:reachable)if(id!=query.native_root && query.native_blocks[id-1].materialized && (query.native_query_version<20 || !query.native_blocks[id-1].parent)) {
        auto cte=d::make_uniq<d::CommonTableExpressionInfo>();cte->query_node=build(id);
        cte->materialized=d::CTEMaterialize::CTE_MATERIALIZE_ALWAYS;
        root->cte_map.map.insert(d::Identifier(cte_name(id)),std::move(cte));
    }
    return root;
}
}
std::vector<std::optional<std::string>> bind_identity_partition_values(
    const NativeQuery &scope, const DataType &type, NativePlanningRuntime &runtime) {
    const auto literals = overwrite_scope_literals(scope);
    const auto target = decode_duckdb_type(type);
    d::Connection connection(runtime.database());
    std::vector<std::optional<std::string>> result;
    connection.context->RunFunctionInTransaction([&] {
        auto node = d::make_uniq<d::SelectNode>();
        node->from_table = d::make_uniq<d::EmptyTableRef>();
        for (const auto &literal : literals)
            node->select_list.push_back(expression(literal, false, nullptr, nullptr, true));
        auto statement = d::make_uniq<d::SelectStatement>();
        statement->node = std::move(node);
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(planner.plan && planner.plan->type == d::LogicalOperatorType::LOGICAL_PROJECTION &&
            planner.plan->expressions.size() == literals.size(), "partition literal binding");
        for (const auto &bound : planner.plan->expressions) {
            auto original = d::ExpressionExecutor::EvaluateScalar(*connection.context, *bound);
            if (original.IsNull()) { result.push_back(std::nullopt); continue; }
            require(original.type() == target || (original.type().IsNumeric() && target.IsNumeric()),
                "partition literal type differs from the identity column; use an explicit cast");
            const auto value = original.DefaultCastAs(target);
            require(d::Value::NotDistinctFrom(value.DefaultCastAs(original.type()), original),
                "partition literal cannot be converted exactly to the identity column");
            std::string bytes;
            const auto little = [&](uint64_t bits, size_t width) {
                for (size_t i = 0; i < width; ++i) bytes += static_cast<char>(bits >> (8 * i));
            };
            switch (type.kind) {
            case TypeKind::Boolean: little(value.GetValue<bool>(), 1); break;
            case TypeKind::Integer: little(static_cast<uint32_t>(value.GetValue<int32_t>()), 4); break;
            case TypeKind::BigInt: little(static_cast<uint64_t>(value.GetValue<int64_t>()), 8); break;
            case TypeKind::Date: {
                const auto date = value.GetValue<d::date_t>();
                require(date.IsFinite(), "infinite partition DATE");
                little(static_cast<uint32_t>(date.days), 4); break;
            }
            case TypeKind::Time: {
                const auto micros = value.GetValue<d::dtime_t>().value;
                require(micros >= 0 && micros < 86400000000LL, "partition TIME outside a day");
                little(static_cast<uint64_t>(micros), 8); break;
            }
            case TypeKind::Timestamp:
            case TypeKind::TimestampTz: {
                const auto timestamp = value.GetValue<d::timestamp_t>();
                require(timestamp.IsFinite(), "infinite partition TIMESTAMP");
                little(static_cast<uint64_t>(timestamp.value), 8); break;
            }
            case TypeKind::Float: little(iceberg_float_bits(value.GetValue<float>()), 4); break;
            case TypeKind::Double: little(iceberg_float_bits(value.GetValue<double>()), 8); break;
            case TypeKind::Varchar:
            case TypeKind::Blob: bytes = d::StringValue::Get(value); break;
            case TypeKind::Uuid: {
                bytes.resize(16);
                d::UUID::ToBlob(value.GetValueUnsafe<d::hugeint_t>(), reinterpret_cast<d::data_ptr_t>(bytes.data()));
                break;
            }
            case TypeKind::Decimal: {
                __int128 unscaled;
                switch (value.type().InternalType()) {
                case d::PhysicalType::INT16: unscaled = value.GetValueUnsafe<int16_t>(); break;
                case d::PhysicalType::INT32: unscaled = value.GetValueUnsafe<int32_t>(); break;
                case d::PhysicalType::INT64: unscaled = value.GetValueUnsafe<int64_t>(); break;
                default: {
                    const auto wide = value.GetValueUnsafe<d::hugeint_t>();
                    unscaled = static_cast<__int128>(wide.upper) * (__int128{1} << 64) + wide.lower;
                }
                }
                const auto bits = static_cast<unsigned __int128>(unscaled);
                for (size_t i = 16; i > 0; --i) bytes += static_cast<char>(bits >> (8 * (i - 1)));
                while (bytes.size() > 1 &&
                    ((static_cast<unsigned char>(bytes[0]) == 0 && !(static_cast<unsigned char>(bytes[1]) & 128)) ||
                     (static_cast<unsigned char>(bytes[0]) == 255 && (static_cast<unsigned char>(bytes[1]) & 128))))
                    bytes.erase(bytes.begin());
                break;
            }
            default: throw std::invalid_argument("unsupported identity partition literal type");
            }
            result.emplace_back(std::move(bytes));
        }
    });
    return result;
}
namespace native_query_detail {
namespace {
// Compile-only projection metadata. Fixed source types/identity/statistics stay
// in the existing connection-local native source registry, not a catalog view.
struct QuerySourceState : d::ClientContextState {
    using Projection = std::vector<std::pair<std::string,std::string>>;
    std::map<uint32_t,Projection> projections;
};
constexpr const char *query_sources_key = "cspark_native_query_sources_v1";
}
d::unique_ptr<d::TableRef> logical_source(d::Connection &connection,uint32_t port) {
    const auto sources=connection.context->registered_state->Get<QuerySourceState>(query_sources_key);
    require(sources && sources->projections.count(port),"native query source not registered");
    const auto &projection=sources->projections.at(port);
    const auto input_alias=d::Identifier("__cspark_source_input_"+std::to_string(port));
    auto function=d::make_uniq<d::FunctionExpression>(d::Identifier(native_source_function(port)),
        d::vector<d::unique_ptr<d::ParsedExpression>>{});
    function->SetQualifiedName(d::QualifiedName("system","main",d::Identifier(native_source_function(port))));
    auto input=d::make_uniq<d::TableFunctionRef>();input->function=std::move(function);input->alias=input_alias;
    auto select=d::make_uniq<d::SelectNode>();select->from_table=std::move(input);
    if(projection.empty())select->select_list.push_back(d::make_uniq<d::StarExpression>());
    else for(const auto &column:projection) {
        // Qualify internal columns: a missing physical column must never bind
        // to an enclosing query's same-named column.
        auto value=d::make_uniq<d::ColumnRefExpression>(d::Identifier(column.first),input_alias);
        value->SetAlias(d::Identifier(column.second));select->select_list.push_back(std::move(value));
    }
    auto statement=d::make_uniq<d::SelectStatement>();statement->node=std::move(select);
    return d::make_uniq<d::SubqueryRef>(std::move(statement));
}
NativeTaskSource register_source(d::Connection &connection,NativeTaskSource logical,const TableDefinition &fixed,const NativePlanningOptions &options) {
    auto physical=logical;
    auto layout=options.source_layout?options.source_layout(logical.identity,fixed):std::optional<NativeSourceLayout>{};
    if(layout) {
        validate_schema(layout->physical_schema);
        require(layout->logical_to_physical.size()==logical.schema.size(),"native source layout mapping width");
        std::set<uint32_t> used;
        for(size_t index=0;index<logical.schema.size();++index) {
            const auto position=layout->logical_to_physical[index];
            require(position<layout->physical_schema.size() && used.insert(position).second,"native source layout mapping position");
            const auto &field=layout->physical_schema[position];const auto &expected=logical.schema[index];
            require(field.name==expected.name && field.type==expected.type && (!field.nullable || expected.nullable),
                "native source layout logical field mismatch");
        }
        physical.schema=layout->physical_schema;
    }
    std::optional<uint64_t> estimated_rows;
    if (fixed.statistics && fixed.statistics->rows_known) {
        require(!fixed.empty_source || fixed.statistics->rows == 0, "empty native source has nonzero row statistics");
        estimated_rows = fixed.statistics->rows;
    }
    NativeSourceRanges ranges;
    if (fixed.statistics) for (size_t index = 0; index < logical.schema.size(); ++index) {
        const auto &field = logical.schema[index];
        const auto found = fixed.statistics->columns.find(field.id);
        const bool usable = found != fixed.statistics->columns.end() && statistics_has_exact_range(found->second, field.type);
        log_planning_decision("source_statistics","source_range_decision",[&](LogRecord &record) {
            record.field("source_port",uint64_t(logical.port)).field("column_id",uint64_t(field.id))
                .field("column",field.name).field("usable",uint64_t(usable));
            if(found==fixed.statistics->columns.end()) {
                record.field("reason","missing-column-statistics")
                    .field("evidence",statistics_unavailable_name(fixed.statistics->column_evidence.unavailable));
                return;
            }
            const auto &column=found->second;
            record.field("has_minimum",uint64_t(column.minimum.has_value()))
                .field("has_maximum",uint64_t(column.maximum.has_value()))
                .field("range_exact",uint64_t(column.range_exact))
                .field("evidence",statistics_unavailable_name(column.range_evidence.unavailable))
                .field("origin",uint64_t(column.range_evidence.origin));
        });
        if (found == fixed.statistics->columns.end()) continue;
        const auto &column = found->second;
        if (!usable) continue;
        const auto position = layout ? layout->logical_to_physical[index] : index;
        const auto type = decode_duckdb_type(field.type);
        const auto bound = [&](int64_t value) {
            return field.type.kind == TypeKind::Date ? d::Value::DATE(d::date_t(static_cast<int32_t>(value))) :
                d::Value::BIGINT(value).DefaultCastAs(type);
        };
        ranges.emplace(static_cast<uint32_t>(position), std::make_pair(bound(*column.minimum), bound(*column.maximum)));
    }
    QuerySourceState::Projection projection;
    if(layout)for(size_t index=0;index<logical.schema.size();++index)
        projection.emplace_back(physical.schema[layout->logical_to_physical[index]].name,logical.schema[index].name);
    auto sources=connection.context->registered_state->GetOrCreate<QuerySourceState>(query_sources_key);
    require(!sources->projections.count(physical.port),"native query source already registered");
    register_native_fragment_source(connection,native_source_definition(physical),estimated_rows,ranges);
    sources->projections.emplace(physical.port,std::move(projection));
    return physical;
}
static d::unique_ptr<d::Expression> bind_bigint_to_text(d::FunctionBindExpressionInput &input) {
    auto argument = std::move(input.children.front());
    if (argument->GetReturnType() != d::LogicalType::BIGINT)
        throw d::BinderException("native BIGINT to TEXT requires a BIGINT source after binding");
    return d::BoundCastExpression::AddCastToType(input.context, std::move(argument), d::LogicalType::VARCHAR);
}

void register_public_sum_result(d::Connection &connection) {
    connection.context->RunFunctionInTransaction([&] {
        d::ScalarFunction function(d::Identifier(public_sum_result_name), {d::LogicalType::ANY},
                                   d::LogicalType::ANY, nullptr, bind_public_sum_result);
        function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        function.SetBindExpressionCallback(lower_public_sum_result);
        d::CreateScalarFunctionInfo info(std::move(function));
        auto &catalog = d::Catalog::GetSystemCatalog(*connection.context);
        catalog.CreateFunction(*connection.context, info);
        d::ScalarFunction bigint_to_text(d::Identifier("__cspark_bigint_to_text"), {d::LogicalType::ANY},
                                         d::LogicalType::VARCHAR, nullptr);
        bigint_to_text.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
        bigint_to_text.SetBindExpressionCallback(bind_bigint_to_text);
        d::CreateScalarFunctionInfo bigint_to_text_info(std::move(bigint_to_text));
        catalog.CreateFunction(*connection.context, bigint_to_text_info);
    });
}
d::unique_ptr<d::QueryNode> build_query(d::Connection &connection,const NativeQuery &query) {return composition_query(connection,query);}
std::vector<NativeTaskSource> bind_sources(d::Connection &connection,const NativeQuery &query,const TableCatalog &fixed,const NativePlanningOptions &options) {
    std::vector<NativeTaskSource> sources;
    for(size_t i=0;i<query.relational->relations.size();++i) {
        const auto &relation=query.relational->relations[i];const auto found=fixed.find(relation.table);
        if(found==fixed.end())throw NativeQueryPlanningError("source_binding","unresolved_source","unresolved native source: "+relation.table);
        const auto &actual=found->second;
        if(actual.schema!=relation.definition.schema || bool(actual.snapshot)!=bool(relation.definition.snapshot))
            throw NativeQueryPlanningError("source_binding","stale_source_signature","stale native source signature: "+relation.table);
        if(actual.snapshot) {
            const auto &a=*actual.snapshot,&b=*relation.definition.snapshot;
            if(a.table_id!=b.table_id || a.catalog_revision!=b.catalog_revision || a.snapshot_id!=b.snapshot_id || a.metadata_uri!=b.metadata_uri)
                throw NativeQueryPlanningError("source_binding","stale_source_snapshot","stale native source snapshot: "+relation.table);
        }
        if((!actual.files.empty() && !actual.object_uris.empty()) ||
            (actual.empty_source?(!actual.files.empty() || !actual.object_uris.empty()):
                (!query.native_analysis_only && actual.files.empty() && actual.object_uris.empty())))
            throw NativeQueryPlanningError("source_binding","unsupported_source","native Query requires fixed files or objects/typed empty: "+relation.table);
        auto source=register_source(connection,NativeTaskSource{relation.id,relation.table,actual.schema},actual,options);
        sources.push_back(std::move(source));
    }
    return sources;
}
} // namespace native_query_detail
NativeQueryPlanningError::NativeQueryPlanningError(std::string phase_value, std::string code_value, const std::string &reason_value)
    : std::invalid_argument("native planning [" + phase_value + "/" + code_value + "]: " + reason_value),
      phase(std::move(phase_value)), code(std::move(code_value)), reason(reason_value) {}
} // namespace lemo
