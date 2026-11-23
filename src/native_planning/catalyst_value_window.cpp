#include "cspark/native_planning/catalyst_value_window.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/value_functions.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <tuple>
namespace cspark {
namespace c=catalyst;namespace d=duckdb;
namespace {
auto callbacks(const d::WindowFunctionCallbacks &f){return std::tie(f.bind,f.bounds,f.sharing,f.global,f.local,f.sink,f.finalize,f.evaluate,f.can_stream,f.streaming_state,f.stream,f.serialize,f.deserialize);}
auto properties(const d::WindowFunctionProperties &p){return std::tie(p.stability,p.null_handling,p.errors,p.collation_handling,p.can_distinct,p.can_filter,p.can_order_by,p.can_exclude,p.can_ignore_nulls);}
void validate(const d::BoundWindowExpression &window,const d::LogicalType &type,bool ignore){
    const auto expected=d::NthValueFun::GetFunction();const auto &fn=window.WindowFunction();
    if(!fn || window.AggregateFunction() || fn->window_enum!=expected.window_enum ||
        callbacks(fn->GetCallbacks())!=callbacks(expected.GetCallbacks()) || properties(fn->GetProperties())!=properties(expected.GetProperties()) ||
        !window.GetReturnType().EqualsIncludingCollation(type) || window.IgnoreNulls()!=ignore || window.GetChildren().size()!=2)
        throw std::invalid_argument("native NthValue is not the fixed builtin value-window implementation");
}
d::unique_ptr<d::BoundWindowExpression> bind_template(d::Connection &connection,const d::LogicalType &type,int32_t offset,bool ignore){
    d::unique_ptr<d::BoundWindowExpression> result;
    connection.context->RunFunctionInTransaction([&]{
        auto &entry=d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,d::QualifiedName(d::Identifier("system"),d::Identifier("main"),d::Identifier("nth_value")));
        d::vector<std::pair<d::Identifier,d::unique_ptr<d::Expression>>> arguments;
        arguments.emplace_back(d::Identifier(),d::make_uniq<d::BoundReferenceExpression>(type,0));
        arguments.emplace_back(d::Identifier(),d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(offset)));
        d::vector<d::LogicalType> orders,arg_orders;d::ErrorData error;
        result=d::FunctionBinder(*connection.context).BindWindowFunction(entry,std::move(arguments),error,orders,arg_orders);
        if(!result)error.Throw();if(!result)throw std::logic_error("native NthValue binding returned no window");
        result->IgnoreNullsMutable()=ignore;result->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;
        result->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;validate(*result,type,ignore);
    });return result;
}
bool same_snapshot(const NativeExpressionSnapshot&a,const NativeExpressionSnapshot&b){return a.version==b.version && a.build==b.build && a.dialect_compatibility_mode==b.dialect_compatibility_mode && a.payload==b.payload && a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable==b.properties.foldable && a.properties.consistent==b.properties.consistent && a.properties.volatile_expression==b.properties.volatile_expression && a.properties.can_throw==b.properties.can_throw;}
class Definition final:public c::NativeNthValueDefinition{
public:
    Definition(d::LogicalType type,int32_t offset,bool ignore,NativeExpressionSnapshot snapshot):type_(std::move(type)),offset_(offset),ignore_(ignore),snapshot_(std::move(snapshot)){}
    const d::LogicalType &input_type()const override{return type_;}int32_t offset()const override{return offset_;}bool ignore_nulls()const override{return ignore_;}
    bool deterministic()const override{return snapshot_.properties.consistent&&!snapshot_.properties.volatile_expression;}
    bool equals(const c::NativeNthValueDefinition&other)const override{const auto*p=dynamic_cast<const Definition*>(&other);return p&&type_.EqualsIncludingCollation(p->type_)&&offset_==p->offset_&&ignore_==p->ignore_&&same_snapshot(snapshot_,p->snapshot_);}
    size_t hash_code()const override{return std::hash<std::string>{}(snapshot_.payload);}
    d::unique_ptr<d::BoundWindowExpression> restore(d::Connection&connection)const{
        auto current=bind_template(connection,type_,offset_,ignore_);
        if(!same_snapshot(snapshot_,snapshot_native_expression(connection,*current)))throw std::invalid_argument("native NthValue binding environment changed; rebind required");
        auto restored=restore_native_expression(connection,snapshot_);auto *window=dynamic_cast<d::BoundWindowExpression*>(restored.get());
        if(!window)throw std::invalid_argument("native NthValue restored a different expression family");validate(*window,type_,ignore_);
        restored.release();return d::unique_ptr<d::BoundWindowExpression>(window);
    }
private:const d::LogicalType type_;const int32_t offset_;const bool ignore_;const NativeExpressionSnapshot snapshot_;
};
class Backend final:public c::OptimizeWindowFunctionsBackend{
public:explicit Backend(std::shared_ptr<d::Connection> connection):connection_(std::move(connection)){if(!connection_)throw std::invalid_argument("native window backend requires connection");}
    std::optional<bool> first_ignore_nulls(const c::AggregateFunction&function)const override{return native_first_ignore_nulls(*connection_,function);}
    std::shared_ptr<const c::NthValue> bind_nth_value(const std::shared_ptr<const c::NthValue>&nth)const override{return bind_native_nth_value(*connection_,nth);}
private:const std::shared_ptr<d::Connection> connection_;
};
}
std::shared_ptr<const c::NthValue> bind_native_nth_value(d::Connection&connection,const std::shared_ptr<const c::NthValue>&nth){
    if (!nth || !nth->children_resolved()) throw std::invalid_argument("native NthValue requires resolved input");
    const auto check = nth->check_input_data_types();
    if (!check.is_success()) throw std::invalid_argument("native NthValue: " + check.message);
    const auto offset=c::IntegerLiteral::unapply(*nth->offset());if(!offset)throw std::invalid_argument("native NthValue non-literal offset not supported");
    auto native=bind_template(connection,nth->input()->data_type(),*offset,nth->ignore_nulls());
    auto definition=std::make_shared<Definition>(nth->input()->data_type(),*offset,nth->ignore_nulls(),snapshot_native_expression(connection,*native));
    auto result=c::CurrentOrigin::with_origin(nth->origin(),[&]{return std::make_shared<c::NthValue>(nth->input(),nth->offset(),nth->ignore_nulls(),std::move(definition));});
    result->copy_tags_from(*nth);return result;
}
std::shared_ptr<const c::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(std::shared_ptr<d::Connection> connection){return std::make_shared<Backend>(std::move(connection));}
d::unique_ptr<d::BoundWindowExpression> compile_native_nth_value_window_expression(d::Connection&connection,const c::WindowExpression&expression,const c::AttributeSeq&input){
    const auto *nth=dynamic_cast<const c::NthValue*>(expression.window_function().get());if(!nth||!nth->binding_matches_input())throw std::invalid_argument("NthValue window requires native binding");
    const auto *definition=dynamic_cast<const Definition*>(nth->definition().get());if(!definition)throw std::invalid_argument("NthValue requires provider-owned native definition");
    const auto spec=expression.window_spec();const auto *frame=dynamic_cast<const c::SpecifiedWindowFrame*>(spec->frame_specification().get());
    if(!spec->resolved()||spec->order_spec().empty()||!frame||!(frame->frame_type()==c::RowFrame)||!dynamic_cast<const c::UnboundedPreceding*>(frame->lower().get())||
        (!dynamic_cast<const c::CurrentRow*>(frame->upper().get())&&!dynamic_cast<const c::UnboundedFollowing*>(frame->upper().get())))
        throw std::invalid_argument("native NthValue requires analyzed ORDER and qualified ROWS frame");
    auto result=definition->restore(connection);result->GetChildrenMutable()[0]=CatalystExpressionCompiler(connection,input).compile(nth->input());
    result->WindowEndMutable()=dynamic_cast<const c::CurrentRow*>(frame->upper().get())?d::WindowBoundary::CURRENT_ROW_ROWS:d::WindowBoundary::UNBOUNDED_FOLLOWING;
    CatalystExpressionCompiler compiler(connection,input);
    for(const auto &partition:spec->partition_spec()){auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));}
    for(const auto &order:spec->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));return result;
}
} // namespace cspark
