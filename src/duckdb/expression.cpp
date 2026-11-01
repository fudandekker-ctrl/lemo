#include "cspark/duckdb/expression.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <algorithm>
#include <optional>

namespace cspark {
namespace {
namespace d = duckdb;
thread_local d::ClientContext *binding_context = nullptr;
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}
bool numeric(DataType type) { return decode_duckdb_type(type).IsNumeric(); }
Expression cast(Expression value, DataType target) { return cast_expression(std::move(value), target); }
struct MetadataBinding {
    std::unique_ptr<d::DuckDB> database;
    std::unique_ptr<d::Connection> connection;
    MetadataBinding() {
        d::DBConfig config;
        config.SetOptionByName(d::Identifier("enable_external_access"), d::Value::BOOLEAN(false));
        config.SetOptionByName(d::Identifier("autoload_known_extensions"), d::Value::BOOLEAN(false));
        config.SetOptionByName(d::Identifier("autoinstall_known_extensions"), d::Value::BOOLEAN(false));
        database = std::make_unique<d::DuckDB>(nullptr, &config);
        connection = std::make_unique<d::Connection>(*database);
    }
};
template <class Function> auto with_binding(Function &&function) {
    if (binding_context) return function(*binding_context);
    // Normal execution borrows its existing context; this fallback is only
    // for descriptor builders outside an execution connection (e.g. fixtures).
    // DuckDB's allocator also owns TLS, which may be initialized after this
    // database. Destroy the database while that TLS is still alive, rather
    // than depending on cross-library thread-exit destructor order.
    MetadataBinding metadata;
    using Result = decltype(function(*metadata.connection->context));
    std::optional<Result> result;
    metadata.connection->context->RunFunctionInTransaction([&] {
        DuckDBExpressionBinding scope(*metadata.connection->context);
        result = function(*metadata.connection->context);
    });
    return std::move(*result);
}
struct ScalarSignature {
    DataType result;
    std::vector<DataType> arguments;
};
d::unique_ptr<d::Expression> metadata_argument(const Expression &value, size_t index, bool constant) {
    const auto type = decode_duckdb_type(value->type);
    if (constant) {
        auto literal = value;
        while (literal->kind == ExpressionKind::Cast) literal = literal->children[0];
        if (literal->kind == ExpressionKind::Integer)
            return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(literal->integer).DefaultCastAs(type));
        if (literal->kind == ExpressionKind::Null)
            return d::make_uniq<d::BoundConstantExpression>(d::Value(type));
    }
    return d::make_uniq<d::BoundColumnRefExpression>(type,d::ColumnBinding(d::TableIndex(1),d::ProjectionIndex(index)));
}
ScalarSignature scalar_signature(const std::string &name, const std::vector<Expression> &arguments,
                                 bool operator_call = false) {
    return with_binding([&](d::ClientContext &context) {
        d::vector<d::unique_ptr<d::Expression>> children;
        for (size_t i = 0; i < arguments.size(); ++i)
            children.push_back(metadata_argument(arguments[i],i,!operator_call && i == 1));
        auto bound = d::FunctionBinder(context).BindScalarFunction(d::Identifier("main"),d::Identifier(name),std::move(children),operator_call);
        ScalarSignature result{encode_duckdb_type(bound->GetReturnType()),{}};
        if (bound->GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION) {
            for (const auto &child : bound->Cast<d::BoundFunctionExpression>().GetChildren())
                result.arguments.push_back(encode_duckdb_type(child->GetReturnType()));
        }
        if (result.arguments.size() != arguments.size()) {
            result.arguments.clear();
            for (const auto &argument : arguments) result.arguments.push_back(argument->type);
        }
        return result;
    });
}
} // namespace
DuckDBExpressionBinding::DuckDBExpressionBinding(d::ClientContext &context) : previous_(binding_context) {
    binding_context = &context;
}
DuckDBExpressionBinding::~DuckDBExpressionBinding() { binding_context = previous_; }

DataType common_numeric_type(DataType left, DataType right) {
    if (left == right) return left;
    const auto a = decode_duckdb_type(left), b = decode_duckdb_type(right);
    require((a.IsNumeric() && b.IsNumeric()) ||
        (a.id() == d::LogicalTypeId::DATE && b.id() == d::LogicalTypeId::TIMESTAMP) ||
        (b.id() == d::LogicalTypeId::DATE && a.id() == d::LogicalTypeId::TIMESTAMP), "no common numeric type");
    return with_binding([&](d::ClientContext &context) {
        return encode_duckdb_type(d::LogicalType::MaxLogicalType(context,a,b));
    });
}
Expression comparison_expression(const std::string &op, Expression left, Expression right) {
    require(left && right,"missing comparison operand");
    require(op == "=" || op == "<>" || op == "<" || op == ">" || op == "<=" || op == ">=","unsupported comparison");
    if (left->type != right->type) {
        require(numeric(left->type) && numeric(right->type),"comparison type mismatch");
        const auto target = with_binding([&](d::ClientContext &context) {
            d::LogicalType type;
            const auto comparison = op == "=" ? d::ExpressionType::COMPARE_EQUAL :
                op == "<>" ? d::ExpressionType::COMPARE_NOTEQUAL : d::ExpressionType::COMPARE_LESSTHAN;
            require(d::BoundComparisonExpression::TryBindComparison(context,decode_duckdb_type(left->type),
                decode_duckdb_type(right->type),type,comparison),"comparison type mismatch");
            return encode_duckdb_type(type);
        });
        left = cast(std::move(left),target); right = cast(std::move(right),target);
    }
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Compare,{TypeKind::Boolean},
        left->nullable || right->nullable,0,0,{},op,0,{left,right}});
}
Expression arithmetic_expression(ExpressionKind kind, Expression left, Expression right) {
    require(left && right,"missing arithmetic operand");
    require(kind == ExpressionKind::Add || kind == ExpressionKind::Subtract ||
        kind == ExpressionKind::Multiply || kind == ExpressionKind::Divide,"unknown arithmetic");
    const auto name = kind == ExpressionKind::Add ? "+" : kind == ExpressionKind::Subtract ? "-" :
        kind == ExpressionKind::Multiply ? "*" : "/";
    const auto signature = scalar_signature(name,{left,right},true);
    const bool nullable = left->nullable || right->nullable;
    left = cast(std::move(left),signature.arguments[0]); right = cast(std::move(right),signature.arguments[1]);
    return std::make_shared<const BoundExpression>(BoundExpression{kind,signature.result,nullable,0,0,{},{},0,{left,right}});
}
DataType sum_type(const DataType &argument) {
    require(numeric(argument),"SUM requires numeric input");
    return with_binding([&](d::ClientContext &context) {
        d::vector<d::LogicalType> types{decode_duckdb_type(argument)};
        auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context,"system","main","sum");
        auto function = entry.functions.GetFunctionByArguments(context,types);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(types[0],d::ColumnBinding(d::TableIndex(1),d::ProjectionIndex(0))));
        auto bound = d::FunctionBinder(context).BindAggregateFunction(function,std::move(arguments),nullptr,d::AggregateType::NON_DISTINCT);
        // Explicit existing LocalPlan/PG public ABI, not a kernel promotion:
        // native integer SUM remains HUGEINT before the checked public CAST.
        if (bound->GetReturnType() == d::LogicalType::HUGEINT)
            return encode_duckdb_type(d::LogicalType::DECIMAL(38,0));
        return encode_duckdb_type(bound->GetReturnType());
    });
}

Expression case_expression(std::vector<Expression> children) {
    require(children.size()>=3 && children.size()%2==1,"CASE arity");
    for(const auto &child:children)require(bool(child),"missing CASE child");
    auto t=children.back()->type;bool nullable=children.back()->nullable;bool known=children.back()->kind!=ExpressionKind::Null;
    for(size_t i=0;i+1<children.size();i+=2){require(children[i]->type==DataType{TypeKind::Boolean},"CASE condition must be boolean");
        if(children[i+1]->kind!=ExpressionKind::Null){t=known?common_numeric_type(t,children[i+1]->type):children[i+1]->type;known=true;}
        nullable|=children[i+1]->nullable;}
    for(size_t i=1;i<children.size();i+=2)children[i]=cast(children[i],t);
    children.back()=cast(children.back(),t);
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Case,t,nullable,0,0,{}, {},0,std::move(children)});
}
Expression scalar_expression(const std::string &name,std::vector<Expression> args) {
    auto contract=scalar_contract(name);
    require(args.size()>=contract.min_args && args.size()<=contract.max_args,"scalar function arity");
    bool nullable=false;for(const auto &arg:args){require(bool(arg),"missing scalar argument");nullable|=arg->nullable;}
    DataType result{TypeKind::Boolean};
    if(contract.family==ScalarFamily::BoundSubquery || contract.family==ScalarFamily::BoundParameter){
        require(args[0]->kind==ExpressionKind::Null && args[1]->kind==ExpressionKind::Integer && args[1]->type==DataType{} && args[1]->integer>0 && args[1]->integer<=10000,"bound semantic identity/type");
        result=args[0]->type;nullable=name!="__cspark_bound_exists" && name!="__cspark_bound_mark_true" && name!="__cspark_bound_series_value";
        require((name!="__cspark_bound_exists" && name!="__cspark_bound_mark" && name!="__cspark_bound_mark_true") || result==DataType{TypeKind::Boolean},"bound predicate subquery type");
        if(name=="__cspark_bound_mark_output"){
            require(args[2]->kind==ExpressionKind::BooleanLiteral && !args[2]->nullable && args[2]->type==DataType{TypeKind::Boolean},"bound output nullability");
            nullable=args[2]->integer!=0;
        }
    }else if(contract.family==ScalarFamily::RegressionPair){
        require(args[0]->type==DataType{TypeKind::Double} && args[1]->type==DataType{TypeKind::Double},"regression pair requires two DOUBLE arguments");result={TypeKind::BigInt};nullable=true;
    }else if(contract.family==ScalarFamily::DeferredError){
        require(args[1]->type==DataType{TypeKind::BigInt} && !args[1]->nullable,"deferred error state requires non-null BIGINT");result=args[0]->type;nullable=args[0]->nullable;
    }else if(contract.family==ScalarFamily::SliceBounds){
        require(args[1]->type==DataType{TypeKind::BigInt} && args[2]->type==DataType{TypeKind::BigInt},"slice bounds require BIGINT");result=args[0]->type;nullable=args[0]->nullable;
    }else if(contract.family==ScalarFamily::ScalarSubqueryValue){
        require(args[1]->type==DataType{TypeKind::BigInt} && !args[1]->nullable,"scalar row count requires non-NULL BIGINT");result=args[0]->type;nullable=true;
    }else if(contract.family==ScalarFamily::RangeBucket){
        require(args[0]->type==args[1]->type && args[0]->type==args[2]->type,"range bounds type mismatch");
        require(args[3]->kind==ExpressionKind::Integer && args[3]->integer>0 && args[3]->integer<=10000,"range bucket count must be fixed");
        require(args[4]->kind==ExpressionKind::BooleanLiteral && args[5]->kind==ExpressionKind::BooleanLiteral,"range sort flags must be fixed");
        result={TypeKind::BigInt};nullable=false;
    }else if(contract.family==ScalarFamily::PartitionHash){
        result={TypeKind::Decimal,20,0};nullable=false;
    }else if(contract.family==ScalarFamily::Extremum){
        result=args[0]->type;nullable=true;for(const auto &arg:args){result=common_numeric_type(result,arg->type);nullable&=arg->nullable;}
        for(auto &arg:args)arg=cast_expression(arg,result);
    }else if(contract.family==ScalarFamily::NullIf){
        comparison_expression("=",args[0],args[1]);result=args[0]->type;nullable=true;
    }else if(contract.family==ScalarFamily::NullSafeEquality){
        args=comparison_expression("=",args[0],args[1])->children;nullable=false;
    }else if(contract.family==ScalarFamily::DateExtract){
        auto part=args[0];while(part->kind==ExpressionKind::Cast && part->type==DataType{TypeKind::Varchar} && part->children[0]->type==part->type)part=part->children[0];
        require(args[0]->type==DataType{TypeKind::Varchar} && (part->kind==ExpressionKind::TextLiteral || part->kind==ExpressionKind::Null),"date extraction field requires fixed text literal or NULL");
        require(args[1]->type==DataType{TypeKind::Date},"date extraction requires DATE");
        if(part->kind!=ExpressionKind::Null){auto field=part->name;for(auto &c:field)if(c>='A' && c<='Z')c=char(c-'A'+'a');
            require(field=="year" || field=="month" || field=="day" || field=="quarter" || field=="doy" || field=="dow" || field=="isodow" || field=="week" || field=="isoyear","unsupported DATE extraction field");
        }
        result={TypeKind::Integer};
    }else if(contract.family==ScalarFamily::BooleanNot)require(args[0]->type==result,"NOT requires boolean");
    else if(contract.family==ScalarFamily::Membership){
        auto common=args[0]->type;for(size_t i=1;i<args.size();++i)common=common_numeric_type(common,args[i]->type);
        for(auto &arg:args)arg=cast_expression(arg,common);
    }else if(contract.family==ScalarFamily::Absolute){
        require(numeric(args[0]->type),"ABS requires numeric input");result=scalar_signature(contract.native_name,args).result;
    }else if(contract.family==ScalarFamily::NumericIntegral || contract.family==ScalarFamily::NumericSign){
        require(numeric(args[0]->type),"numeric scalar requires numeric input");
        if(contract.family==ScalarFamily::NumericSign) {
            // Existing LocalPlan SIGN result ABI is an explicit compatibility cast.
            result=args[0]->type;if(result.kind==TypeKind::Decimal)result.scale=0;
        } else if(args[0]->type.kind==TypeKind::SmallInt || args[0]->type.kind==TypeKind::Integer || args[0]->type.kind==TypeKind::BigInt)
            result=args[0]->type; // PG integral FLOOR/CEIL are identity.
        else result=scalar_signature(contract.native_name,args).result;
    }else if(contract.family==ScalarFamily::Modulo){
        for(const auto &arg:args)require(numeric(arg->type) && arg->type.kind!=TypeKind::Float && arg->type.kind!=TypeKind::Double,"MOD requires integer or DECIMAL");
        result=common_numeric_type(args[0]->type,args[1]->type);for(auto &arg:args)arg=cast_expression(arg,result);
        result=scalar_signature(contract.native_name,args).result;
    }else if(contract.family==ScalarFamily::Round || contract.family==ScalarFamily::Truncate){
        require(numeric(args[0]->type),"ROUND/TRUNC requires numeric input");result=args[0]->type;
        require(contract.family!=ScalarFamily::Truncate || args.size()==1 || (result.kind!=TypeKind::Float && result.kind!=TypeKind::Double),"two-argument TRUNC requires integer or DECIMAL");
        if(args.size()==2){require(args[1]->type.kind==TypeKind::SmallInt || args[1]->type.kind==TypeKind::Integer || args[1]->type.kind==TypeKind::BigInt,"ROUND scale requires integer");args[1]=cast_expression(args[1],{TypeKind::Integer});}
        if(contract.family==ScalarFamily::Truncate && args.size()==2) {
            auto scale=args[1];while(scale->kind==ExpressionKind::Cast)scale=scale->children[0];
            if(scale->kind==ExpressionKind::Null) {
                // The PG strict NULL result is deliberately retained instead
                // of asking DuckDB's non-NULL decimal scale binder to accept it.
                return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,result,nullable,0,0,{},name,0,std::move(args)});
            }
        }
        if(contract.family!=ScalarFamily::Truncate || (result.kind!=TypeKind::SmallInt && result.kind!=TypeKind::Integer && result.kind!=TypeKind::BigInt))
            result=scalar_signature(contract.native_name,args).result;
    }else if(contract.family==ScalarFamily::TextRepeat){
        result={TypeKind::Varchar};require(args[0]->type==result,"REPEAT requires text");
        require(args[1]->type.kind==TypeKind::SmallInt || args[1]->type.kind==TypeKind::Integer || args[1]->type.kind==TypeKind::BigInt,"REPEAT count requires integer");
        args[1]=cast_expression(args[1],{TypeKind::Integer});
    }else if(contract.family==ScalarFamily::TextPad){
        result={TypeKind::Varchar};require(args[0]->type==result && (args.size()==2 || args[2]->type==result),"padding requires text source and fill");
        require(args[1]->type.kind==TypeKind::SmallInt || args[1]->type.kind==TypeKind::Integer || args[1]->type.kind==TypeKind::BigInt,"padding length requires integer");
        args[1]=cast_expression(args[1],{TypeKind::Integer});
    }else if(contract.family==ScalarFamily::Substring || contract.family==ScalarFamily::TextSlice){
        result={TypeKind::Varchar};require(args[0]->type==result,"SUBSTRING requires text");
        for(size_t i=1;i<args.size();++i){require(args[i]->type.kind==TypeKind::SmallInt || args[i]->type.kind==TypeKind::Integer || args[i]->type.kind==TypeKind::BigInt,"SUBSTRING index requires integer");args[i]=cast_expression(args[i],{TypeKind::BigInt});}
    }else{
        for(const auto &arg:args)require(arg->type==DataType{TypeKind::Varchar},"string scalar requires text arguments");
        if(contract.family==ScalarFamily::TextCase || contract.family==ScalarFamily::TextTransform)result={TypeKind::Varchar};
        if(contract.family==ScalarFamily::TextMeasure || contract.family==ScalarFamily::TextPosition)result={TypeKind::Integer};
        if(contract.family==ScalarFamily::TextConcat){result={TypeKind::Varchar};nullable=false;}
        if(contract.family==ScalarFamily::TextConcatWs){result={TypeKind::Varchar};nullable=args[0]->nullable;}
    }
    return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::Scalar,result,nullable,0,0,{},name,0,std::move(args)});
}
// Explicit PG FLOAT8 round compatibility: ties to even, unlike native round.
Expression round_even_expression(Expression argument) {
    require(argument && argument->type==DataType{TypeKind::Double},"round-even requires DOUBLE");
    auto rounded=scalar_expression("round",{argument});
    auto half=std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::DoubleLiteral,{TypeKind::Double},false,0,0,{},"0.5",0,{}});
    auto difference=arithmetic_expression(ExpressionKind::Subtract,argument,rounded);
    auto reverse=arithmetic_expression(ExpressionKind::Subtract,rounded,argument);
    auto tie=boolean_expression(ExpressionKind::Or,{comparison_expression("=",difference,half),comparison_expression("=",reverse,half)});
    auto even=arithmetic_expression(ExpressionKind::Multiply,scalar_expression("round",{arithmetic_expression(ExpressionKind::Divide,argument,integer_expression(2))}),integer_expression(2));
    return case_expression({tie,even,rounded});
}
void validate_duckdb_expression_signature(const Expression &value) {
    require(bool(value),"missing expression signature");
    Expression inferred;
    switch (value->kind) {
    case ExpressionKind::Scalar: inferred=scalar_expression(value->name,value->children); break;
    case ExpressionKind::Add: case ExpressionKind::Subtract: case ExpressionKind::Multiply: case ExpressionKind::Divide:
        require(value->children.size()==2,"arithmetic arity");
        inferred=arithmetic_expression(value->kind,value->children[0],value->children[1]); break;
    default: return;
    }
    require(inferred->type==value->type && inferred->nullable==value->nullable,"DuckDB expression result contract");
    require(inferred->children.size()==value->children.size(),"DuckDB expression child count");
    for(size_t i=0;i<value->children.size();++i)
        require(inferred->children[i]->type==value->children[i]->type,"DuckDB expression requires explicit argument types");
}
} // namespace cspark
