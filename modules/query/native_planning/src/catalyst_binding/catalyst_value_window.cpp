#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/window/value_functions.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <tuple>
namespace lemo {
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
    using Fields = c::PlanningFields<c::QualifiedNative<d::LogicalType>, int32_t, bool, c::QualifiedNative<NativeExpressionSnapshot>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, d::LogicalType type, int32_t offset, bool ignore, NativeExpressionSnapshot snapshot) {
        auto value_0 = c::qualify_native(std::move(type));
        auto value_1 = offset;
        auto value_2 = ignore;
        auto value_3 = c::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3)))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeNthValueDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeNthValueDefinition::Trace(v); fields_.Trace(v); }
    const d::LogicalType &input_type()const override{return stored_type();}int32_t offset()const override{return stored_offset();}bool ignore_nulls()const override{return stored_ignore();}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}
    bool equals(const c::NativeNthValueDefinition&other)const override{const auto*p=dynamic_cast<const Definition*>(&other);return p&&stored_type().EqualsIncludingCollation(p->stored_type())&&stored_offset()==p->stored_offset()&&stored_ignore()==p->stored_ignore()&&same_snapshot(stored_snapshot(),p->stored_snapshot());}
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload);}
    d::unique_ptr<d::BoundWindowExpression> restore(d::Connection&connection)const{
        auto current=bind_template(connection,stored_type(),stored_offset(),stored_ignore());
        if(!same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current)))throw std::invalid_argument("native NthValue binding environment changed; rebind required");
        auto restored=restore_native_expression(connection,stored_snapshot());auto *window=dynamic_cast<d::BoundWindowExpression*>(restored.get());
        if(!window)throw std::invalid_argument("native NthValue restored a different expression family");validate(*window,stored_type(),stored_ignore());
        restored.release();return d::unique_ptr<d::BoundWindowExpression>(window);
    }
private:
    const Fields fields_;
    const d::LogicalType &stored_type() const { return fields_.get<0>().get(); }
    const int32_t &stored_offset() const { return fields_.get<1>(); }
    const bool &stored_ignore() const { return fields_.get<2>(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }

};
class Backend final : public c::OptimizeWindowFunctionsBackend {
    using Fields = c::PlanningFields<c::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&value) noexcept : fields(std::move(value)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<Backend>;
    static Prepared prepare(c::PlanningOwnerAccess &, NativePlanningConnection connection) {
        if (!connection) throw std::invalid_argument("native window backend requires connection");
        return {GCArgs(Fields(std::make_tuple(c::qualify_native(std::move(connection)))))};
    }
public:
    Backend(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::OptimizeWindowFunctionsBackend(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::OptimizeWindowFunctionsBackend::Trace(visitor); fields_.Trace(visitor); }
    std::optional<bool> first_ignore_nulls(const c::AggregateFunction &function) const override {
        return native_first_ignore_nulls(*connection(), function);
    }
    execution::PlanningBorrow<const c::NthValue> bind_nth_value(const execution::PlanningBorrow<const c::NthValue> &nth) const override {
        return bind_native_nth_value(*connection(), nth);
    }
private:
    const Fields fields_;
    std::shared_ptr<d::Connection> connection() const { return fields_.get<0>().get().get(); }
};
}
void validate_native_nth_value_window(const d::BoundWindowExpression &window) {
    validate(window,window.GetReturnType(),window.IgnoreNulls());
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()) ||
        window.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT)
        throw std::invalid_argument("native NthValue Window argument types differ from its fixed kernel");
}
execution::PlanningBorrow<const c::NthValue> bind_native_nth_value(d::Connection&connection,const execution::PlanningBorrow<const c::NthValue>&nth){
    auto access = execution::CurrentAccess::get();
    if (!nth || !nth->children_resolved()) throw std::invalid_argument("native NthValue requires resolved input");
    const auto check = nth->check_input_data_types();
    if (!check.is_success()) throw std::invalid_argument("native NthValue: " + check.message);
    auto offset_expression = nth->offset();
    auto offset = c::IntegerLiteral::unapply(*offset_expression);
    if (!offset) {
        const auto value = CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(offset_expression);
        if (value.type()!=d::LogicalType::INTEGER || value.IsNull() || value.GetValue<int32_t>()<=0)
            throw std::invalid_argument("native NthValue: VALUE_OUT_OF_RANGE offset requires a non-NULL positive INTEGER");
        offset = value.GetValue<int32_t>();
        offset_expression = c::CurrentOrigin::with_origin(offset_expression->origin(), [&] {
            return c::NodeFactory<c::Literal>::make(access,value,offset_expression->type_annotations());
        });
    }
    auto native=bind_template(connection,nth->input()->data_type(),*offset,nth->ignore_nulls());
    auto definition=c::NodeFactory<Definition>::make(access, nth->input()->data_type(),*offset,nth->ignore_nulls(),snapshot_native_expression(connection,*native));
    auto result=c::CurrentOrigin::with_origin(nth->origin(),[&]{return c::NodeFactory<c::NthValue>::make(access, nth->input(),offset_expression,nth->ignore_nulls(),std::move(definition));});
    result->copy_tags_from(*nth);return result;
}
execution::PlanningBorrow<const c::OptimizeWindowFunctionsBackend> make_native_window_functions_backend(
    c::PlanningOwnerAccess &access, NativePlanningConnection connection) {
    return c::NodeFactory<Backend>::make(access, std::move(connection));
}
d::unique_ptr<d::BoundWindowExpression> restore_native_nth_value(d::Connection &connection,const c::NthValue &nth) {
    if(!nth.binding_matches_input())throw std::invalid_argument("NthValue window requires native binding");
    const auto *definition=dynamic_cast<const Definition*>(nth.definition().operator->());
    if(!definition)throw std::invalid_argument("NthValue requires provider-owned native definition");
    return definition->restore(connection);
}
d::unique_ptr<d::BoundWindowExpression> compile_native_nth_value_window_expression(d::Connection&connection,const c::WindowExpression&expression,const c::AttributeSeq&input){
    const auto *nth=dynamic_cast<const c::NthValue*>(expression.window_function().operator->());if(!nth||!nth->binding_matches_input())throw std::invalid_argument("NthValue window requires native binding");
    const auto spec=expression.window_spec();const auto *frame=dynamic_cast<const c::SpecifiedWindowFrame*>(spec->frame_specification().operator->());
    const bool rows=frame && frame->frame_type()==c::RowFrame;
    const bool prefix=frame && (rows || frame->frame_type()==c::RangeFrame) && dynamic_cast<const c::CurrentRow*>(frame->upper().operator->());
    const bool whole=rows && dynamic_cast<const c::UnboundedFollowing*>(frame->upper().operator->());
    if(!spec->resolved()||spec->order_spec().empty()||!frame||!dynamic_cast<const c::UnboundedPreceding*>(frame->lower().operator->())||(!prefix&&!whole))
        throw std::invalid_argument("native NthValue requires analyzed ORDER and whole ROWS or ordered ROWS/RANGE prefix frame");
    auto result=restore_native_nth_value(connection,*nth);result->GetChildrenMutable()[0]=CatalystExpressionCompiler(connection,input).compile(nth->input());
    result->WindowEndMutable()=whole?d::WindowBoundary::UNBOUNDED_FOLLOWING:
        rows?d::WindowBoundary::CURRENT_ROW_ROWS:d::WindowBoundary::CURRENT_ROW_RANGE;
    CatalystExpressionCompiler compiler(connection,input);
    for(const auto &partition:spec->partition_spec()){auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));}
    for(const auto &order:spec->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));return result;
}
} // namespace lemo
