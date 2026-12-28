#include "expression_comparison.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_value_window.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/window_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <tuple>
#include <limits>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
d::ExpressionType value_window_type(c::NativeValueWindowKind kind) {
    if (kind == c::NativeValueWindowKind::Lead) return d::ExpressionType::WINDOW_LEAD;
    if (kind == c::NativeValueWindowKind::Lag) return d::ExpressionType::WINDOW_LAG;
    if (kind == c::NativeValueWindowKind::LastValue) return d::ExpressionType::WINDOW_LAST_VALUE;
    return d::ExpressionType::WINDOW_NTH_VALUE;
}
d::unique_ptr<d::BoundWindowExpression> bind_template(d::Connection &connection,
        const d::LogicalType &type, int32_t offset, bool ignore,
        c::NativeValueWindowKind kind = c::NativeValueWindowKind::NthValue,
        const d::LogicalType *fallback = nullptr) {
    d::unique_ptr<d::BoundWindowExpression> result;
    connection.context->RunFunctionInTransaction([&]{
        auto &entry=d::Catalog::GetEntry<d::WindowFunctionCatalogEntry>(*connection.context,d::QualifiedName(d::Identifier("system"),d::Identifier("main"),d::Identifier(kind==c::NativeValueWindowKind::Lead?"lead":kind==c::NativeValueWindowKind::Lag?"lag":kind==c::NativeValueWindowKind::LastValue?"last_value":"nth_value")));
        d::vector<std::pair<d::Identifier,d::unique_ptr<d::Expression>>> arguments;
        arguments.emplace_back(d::Identifier(),d::make_uniq<d::BoundReferenceExpression>(type,0));
        if(kind!=c::NativeValueWindowKind::LastValue)
            arguments.emplace_back(d::Identifier(),d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(offset)));
        if (kind == c::NativeValueWindowKind::Lead || kind == c::NativeValueWindowKind::Lag) {
            if (fallback)
                arguments.emplace_back(d::Identifier(), d::make_uniq<d::BoundReferenceExpression>(*fallback, 2));
            else
                arguments.emplace_back(d::Identifier(), d::make_uniq<d::BoundConstantExpression>(d::Value(type)));
        }
        d::vector<d::LogicalType> orders,arg_orders;d::ErrorData error;
        result=d::FunctionBinder(*connection.context).BindWindowFunction(entry,std::move(arguments),error,orders,arg_orders);
        if(!result)error.Throw();if(!result)throw std::logic_error("native NthValue binding returned no window");
        result->IgnoreNullsMutable()=ignore;result->WindowStartMutable()=d::WindowBoundary::UNBOUNDED_PRECEDING;
        result->WindowEndMutable()=d::WindowBoundary::CURRENT_ROW_ROWS;validate_native_value_window_kernel(*result,type,ignore,value_window_type(kind));
    });return result;
}
class Definition final:public c::NativeNthValueDefinition{
    using Fields = c::PlanningFields<c::QualifiedNative<d::LogicalType>, int32_t, bool, c::QualifiedNative<NativeExpressionSnapshot>, c::NativeValueWindowKind>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, d::LogicalType type, int32_t offset, bool ignore, NativeExpressionSnapshot snapshot, c::NativeValueWindowKind kind=c::NativeValueWindowKind::NthValue) {
        auto value_0 = c::qualify_native(std::move(type));
        auto value_1 = offset;
        auto value_2 = ignore;
        auto value_3 = c::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), kind))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeNthValueDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeNthValueDefinition::Trace(v); fields_.Trace(v); }
    c::NativeValueWindowKind value_window_kind() const override { return fields_.get<4>(); }
    const d::LogicalType &input_type()const override{return stored_type();}int32_t offset()const override{return stored_offset();}bool ignore_nulls()const override{return stored_ignore();}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}
    bool equals(const c::NativeNthValueDefinition&other)const override{const auto*p=dynamic_cast<const Definition*>(&other);return p&&value_window_kind()==p->value_window_kind()&&stored_type().EqualsIncludingCollation(p->stored_type())&&stored_offset()==p->stored_offset()&&stored_ignore()==p->stored_ignore()&&binding_detail::same_snapshot(stored_snapshot(),p->stored_snapshot());}
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload);}
    d::unique_ptr<d::BoundWindowExpression> restore(d::Connection&connection)const{
        auto current=bind_template(connection,stored_type(),stored_offset(),stored_ignore(),value_window_kind());
        if(!binding_detail::same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current)))throw std::invalid_argument("native NthValue binding environment changed; rebind required");
        auto restored=restore_native_expression(connection,stored_snapshot());auto *window=dynamic_cast<d::BoundWindowExpression*>(restored.get());
        if(!window)throw std::invalid_argument("native NthValue restored a different expression family");validate_native_value_window_kernel(*window,stored_type(),stored_ignore(),value_window_type(value_window_kind()));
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
    bool supports_window_group_limit(const c::Window &window, const c::Expression::Ptr &rank) const override {
        auto access=c::CurrentAccess::get();
        // The ordered candidate fragment cannot carry the private wide
        // integer boundary representation. Keep the complete Window instead.
        for (const auto &attribute : window.child()->output()) {
            const auto type = attribute->data_type().id();
            if (type == d::LogicalTypeId::HUGEINT || type == d::LogicalTypeId::UHUGEINT) return false;
        }
        for (const auto &named:window.window_expressions()) {
            const auto alias=access.cast<const c::Alias>(named);
            const auto value=alias?access.cast<const c::WindowExpression>(alias->child()):c::PlanningBorrow<const c::WindowExpression>{};
            if (value && access.cast<const c::BoundValueWindow>(value->window_function())) return false;
        }
        const auto function=access.cast<const c::RankingWindowFunction>(rank);
        if(!function || !function->binding_matches_input())
            throw std::invalid_argument("native WindowGroupLimit qualification requires its bound ranking function");
        const auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
            c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
        const auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,window.partition_spec(),window.order_spec(),frame);
        const auto expression=c::NodeFactory<c::WindowExpression>::make(access,function,spec);
        const auto native=compile_native_ranking_window_expression(*connection(),*expression,c::AttributeSeq(window.child()->output()));
        for(const auto &key:native->Partitions())
            if(!dynamic_cast<const d::BoundReferenceExpression *>(key.get()))return false;
        for(const auto &order:native->OrderBy())
            if(!dynamic_cast<const d::BoundReferenceExpression *>(order.expression.get()))return false;
        return true;
    }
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
d::LogicalType bind_native_lead_lag_default_type(d::Connection &connection, c::NativeValueWindowKind kind,
        const d::LogicalType &input, const d::LogicalType &fallback) {
    if (kind != c::NativeValueWindowKind::Lead && kind != c::NativeValueWindowKind::Lag)
        throw std::invalid_argument("native navigation default requires Lead or Lag");
    auto bound = bind_template(connection, input, 1, false, kind, &fallback);
    validate_native_lead_lag_window(*bound);
    return bound->GetChildren()[2]->GetReturnType();
}
d::unique_ptr<d::BoundWindowExpression> bind_native_last_value_window(d::Connection &connection,const d::LogicalType &type,bool ignore) {
    return bind_template(connection,type,0,ignore,c::NativeValueWindowKind::LastValue);
}
execution::PlanningBorrow<const c::LeadLag> bind_native_lead_lag(d::Connection &connection,const execution::PlanningBorrow<const c::LeadLag> &function) {
    auto access=c::CurrentAccess::get();
    if(!function || (!access.cast<const c::Lead>(function) && !access.cast<const c::Lag>(function)) || !function->children_resolved())
        throw std::invalid_argument("native Lead/Lag requires its concrete descriptor and resolved operands");
    const auto check=function->check_input_data_types();
    if(!check.is_success())throw std::invalid_argument("native Lead/Lag: "+check.message);
    auto control=function->input_offset();auto count=c::IntegerLiteral::unapply(*control);
    if(!count) {
        auto value=CatalystExpressionCompiler(connection,c::AttributeSeq({})).evaluate_constant(control);
        if(value.type()!=d::LogicalType::INTEGER || value.IsNull())throw std::invalid_argument("native Lead/Lag offset must be non-NULL INTEGER");
        count=value.GetValue<int32_t>();
        const auto original=control;
        control=c::CurrentOrigin::with_origin(original->origin(),[&]{return c::NodeFactory<c::Literal>::make(access,std::move(value),original->type_annotations());});
        control->copy_tags_from(*original);
    }
    if(!function->is_lead() && *count==std::numeric_limits<int32_t>::min())
        throw std::invalid_argument("native Lag source offset negation overflows INTEGER");
    auto value=function->default_value();
    if(value->data_type()==d::LogicalType::SQLNULL) {
        const auto literal=access.cast<const c::Literal>(value);
        if(!literal || !literal->value().IsNull())throw std::invalid_argument("Lead/Lag NULL default must be a literal");
        const auto original=value;
        value=c::CurrentOrigin::with_origin(original->origin(),[&] {
            return c::NodeFactory<c::Literal>::make(access,d::Value(function->input()->data_type()),function->input()->type_annotations());
        });
        value->copy_tags_from(*original);
    }
    if(!value->data_type().EqualsIncludingCollation(function->input()->data_type()) ||
        !c::same_type_annotations(value->type_annotations(),function->input()->type_annotations()))
        throw std::invalid_argument("native Lead/Lag default requires its prepared input type and annotations");
    const auto kind=function->is_lead()?c::NativeValueWindowKind::Lead:c::NativeValueWindowKind::Lag;
    auto native=bind_template(connection,function->input()->data_type(),*count,function->ignore_nulls(),kind);
    auto definition=c::NodeFactory<Definition>::make(access,function->input()->data_type(),*count,function->ignore_nulls(),snapshot_native_expression(connection,*native),kind);
    auto result=c::CurrentOrigin::with_origin(function->origin(),[&]()->execution::PlanningBorrow<const c::LeadLag>{
        if(function->is_lead())return c::NodeFactory<c::Lead>::make(access,function->input(),control,value,function->ignore_nulls(),definition);
        return c::NodeFactory<c::Lag>::make(access,function->input(),control,value,function->ignore_nulls(),definition);
    });
    result->copy_tags_from(*function);return result;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_lead_lag_kernel(d::Connection &connection,const c::WindowExpression &expression,const c::AttributeSeq &input,bool presence) {
    const auto function=c::CurrentAccess::get().cast<const c::LeadLag>(expression.window_function());
    const auto frame=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression.window_spec()->frame_specification());
    if(!function || !function->binding_matches_input() || !expression.window_spec()->resolved() ||
        expression.window_spec()->order_spec().empty() || !frame || frame->exclusion()!=c::WindowFrameExclusion::NoOthers || !(frame->frame_type()==c::RowFrame) ||
        !frame->lower()->fast_equals(*function->offset()) || !frame->upper()->fast_equals(*function->offset()))
        throw std::invalid_argument("native Lead/Lag requires its actual analyzed ORDER and fake offset frame");
    const auto definition=c::CurrentAccess::get().cast<const Definition>(function->definition());
    if(!definition)throw std::invalid_argument("Lead/Lag requires the native definition owner");
    auto result=definition->restore(connection);
    if(presence)result=bind_template(connection,d::LogicalType::BOOLEAN,definition->offset(),
        function->ignore_nulls() && definition->offset()!=0,definition->value_window_kind());
    else result->GetChildrenMutable()[0]=CatalystExpressionCompiler(connection,input).compile(function->input());
    CatalystExpressionCompiler compiler(connection,input);
    for(const auto &partition:expression.window_spec()->partition_spec()) {
        auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));
    }
    for(const auto &order:expression.window_spec()->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));
    apply_native_basic_window_frame(connection,*result,*frame);return result;
}
d::unique_ptr<d::BoundWindowExpression> compile_native_runtime_value_window(
        d::Connection &connection, const c::WindowExpression &expression, const c::AttributeSeq &input) {
    auto access=c::CurrentAccess::get();
    const auto function=access.cast<const c::BoundValueWindow>(expression.window_function());
    const auto spec=expression.window_spec();
    const auto frame=access.cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
    if (!function || function->function_name()=="ntile" || !function->children_resolved() ||
        !function->check_input_data_types().is_success() || !spec->resolved() || !frame ||
        !native_basic_window_frame_supported(*frame,!spec->order_spec().empty()))
        throw std::invalid_argument("native runtime value Window requires resolved arguments and its actual frame");

    const auto kind=function->function_name()=="lead"?c::NativeValueWindowKind::Lead:
        function->function_name()=="lag"?c::NativeValueWindowKind::Lag:c::NativeValueWindowKind::NthValue;
    auto result=bind_template(connection,function->data_type(),1,false,kind);
    CatalystExpressionCompiler compiler(connection,input);
    const auto arguments=function->children();
    auto &native_arguments=result->GetChildrenMutable();
    native_arguments[0]=compiler.compile(arguments[0]);
    if (arguments.size()>1)
        native_arguments[1]=d::BoundCastExpression::AddCastToType(
            *connection.context,compiler.compile(arguments[1]),native_arguments[1]->GetReturnType());
    if (arguments.size()>2) {
        auto fallback=compiler.compile(arguments[2]);
        if (!fallback->GetReturnType().EqualsIncludingCollation(function->data_type()))
            throw std::invalid_argument("native runtime value Window default type changed");
        native_arguments[2]=std::move(fallback);
    }
    if (kind==c::NativeValueWindowKind::NthValue) validate_native_nth_value_window(*result);
    else validate_native_lead_lag_window(*result);

    for (const auto &partition:spec->partition_spec()) {
        auto key=prepare_native_grouping_key(connection,compiler.compile(partition));
        result->PartitionsMutable().push_back(std::move(key.key));
    }
    for (const auto &order:spec->order_spec()) result->OrderByMutable().push_back(compiler.compile_order(*order));
    apply_native_basic_window_frame(connection,*result,*frame);
    return result;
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
    if(!spec->resolved() || spec->order_spec().empty() || !frame || !native_basic_window_frame_supported(*frame,true))
        throw std::invalid_argument("native NthValue requires analyzed ORDER and its native frame");
    auto result=restore_native_nth_value(connection,*nth);result->GetChildrenMutable()[0]=CatalystExpressionCompiler(connection,input).compile(nth->input());
    CatalystExpressionCompiler compiler(connection,input);
    for(const auto &partition:spec->partition_spec()){auto key=prepare_native_grouping_key(connection,compiler.compile(partition));result->PartitionsMutable().push_back(std::move(key.key));}
    for(const auto &order:spec->order_spec())result->OrderByMutable().push_back(compiler.compile_order(*order));
    apply_native_basic_window_frame(connection,*result,*frame);return result;
}
} // namespace lemo
