#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace c=catalyst;namespace d=duckdb;
namespace {
std::string default_collation(d::Connection &connection){
    std::string result;connection.context->RunFunctionInTransaction([&]{result=d::Settings::Get<d::DefaultCollationSetting>(*connection.context);});return result;
}
const char *name(c::StringUnaryKind kind){
    switch(kind){case c::StringUnaryKind::Length:return "length";case c::StringUnaryKind::BitLength:return "bit_length";
    case c::StringUnaryKind::OctetLength:return "octet_length";case c::StringUnaryKind::Ascii:return "ascii";case c::StringUnaryKind::Chr:return "chr";}
    throw std::invalid_argument("invalid StringUnary kind");
}
d::unique_ptr<d::Expression> bind_template(d::Connection &connection,c::StringUnaryKind kind,const std::vector<c::AnnotatedType> &types){
    if(types.size()!=1)throw std::invalid_argument("StringUnary input arity");
    const char *function_name=name(kind);
    if(kind==c::StringUnaryKind::Length && types[0].native_type.id()==d::LogicalTypeId::BLOB)function_name="octet_length";
    if(kind==c::StringUnaryKind::OctetLength && types[0].native_type.id()==d::LogicalTypeId::VARCHAR)function_name="strlen";
    d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(types[0].native_type,0));
    return bind_native_scalar(connection,"main",function_name,std::move(arguments));
}
bool introduces_null(const d::Expression &expression){
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(&expression);if(!function || function->GetChildren().size()!=1)return true;
    for(size_t i=0;i<1;++i){const auto *reference=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[i].get());if(!reference || reference->Index()!=i)return true;}
    return false;
}
bool same_snapshot(const NativeExpressionSnapshot &a,const NativeExpressionSnapshot &b){
    return a.version==b.version && a.build==b.build && a.payload==b.payload && a.dialect_compatibility_mode==b.dialect_compatibility_mode &&
        a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable==b.properties.foldable &&
        a.properties.consistent==b.properties.consistent && a.properties.volatile_expression==b.properties.volatile_expression && a.properties.can_throw==b.properties.can_throw;
}
bool same_kernels(const d::Expression &a,const d::Expression &b){
    if(a.GetExpressionClass()!=b.GetExpressionClass() || !a.GetReturnType().EqualsIncludingCollation(b.GetReturnType()))return false;
    const auto *af=dynamic_cast<const d::BoundFunctionExpression *>(&a),*bf=dynamic_cast<const d::BoundFunctionExpression *>(&b);
    if(bool(af)!=bool(bf))return false;
    if(af && (!(af->Function().GetCallbacks()==bf->Function().GetCallbacks()) || !(af->Function().GetProperties()==bf->Function().GetProperties())))return false;
    std::vector<const d::Expression *> left,right;d::ExpressionIterator::EnumerateChildren(a,[&](const auto &e){left.push_back(&e);});d::ExpressionIterator::EnumerateChildren(b,[&](const auto &e){right.push_back(&e);});
    if(left.size()!=right.size())return false;for(size_t i=0;i<left.size();++i)if(!same_kernels(*left[i],*right[i]))return false;return true;
}
class Definition final:public c::NativeStringUnaryDefinition{
    using Fields = c::PlanningFields<c::StringUnaryKind, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, std::string, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, c::StringUnaryKind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot, std::string collation, bool nullable, bool null_intolerant) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(arguments));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = std::move(collation);
        auto value_5 = nullable;
        auto value_6 = null_intolerant;
        auto value_7 = std::string(name(kind));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6), std::move(value_7)))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeStringUnaryDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeStringUnaryDefinition::Trace(v); fields_.Trace(v); }
    c::StringUnaryKind kind()const override{return stored_kind();}
    std::vector<c::AnnotatedType> input_types()const override{return stored_arguments();}
    const c::AnnotatedType &result_type()const override{return stored_result();}
    const std::string &debug_name()const override{return stored_name();}
    bool result_nullable()const override{return stored_nullable();}bool null_intolerant()const override{return stored_null_intolerant();}
    bool deterministic()const override{return stored_snapshot().properties.consistent&&!stored_snapshot().properties.volatile_expression;}bool throwable()const override{return stored_snapshot().properties.can_throw;}
    bool equals(const c::NativeScalarFunction &other)const override{
        const auto *definition=dynamic_cast<const Definition *>(&other);return definition&&stored_kind()==definition->stored_kind()&&stored_arguments()==definition->stored_arguments()&&stored_collation()==definition->stored_collation()&&stored_nullable()==definition->stored_nullable()&&stored_null_intolerant()==definition->stored_null_intolerant()&&same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code()const override{return std::hash<std::string>{}(stored_snapshot().payload)^std::hash<std::string>{}(stored_collation())^(static_cast<size_t>(stored_kind())<<3);}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        if(default_collation(connection)!=stored_collation())throw std::invalid_argument("StringUnary default collation environment changed");
        auto current=bind_template(connection,stored_kind(),stored_arguments());if(introduces_null(*current)!=stored_nullable() || current->PropagatesNullValues()!=stored_null_intolerant() || !same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current)))throw std::invalid_argument("StringUnary native binding environment changed");
        auto restored=restore_native_expression(connection,stored_snapshot());if(!same_kernels(*current,*restored))throw std::invalid_argument("StringUnary native kernel changed");return restored;
    }
private:
    const Fields fields_;
    const c::StringUnaryKind &stored_kind() const { return fields_.get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    const std::string &stored_collation() const { return fields_.get<4>(); }
    const bool &stored_nullable() const { return fields_.get<5>(); }
    const bool &stored_null_intolerant() const { return fields_.get<6>(); }
    const std::string &stored_name() const { return fields_.get<7>(); }

};
}
template<class Node>
execution::PlanningBorrow<const Node> bind_node(d::Connection &connection,const execution::PlanningBorrow<const Node> &expression){
    auto access = execution::CurrentAccess::get();
    if(!expression || !expression->children_resolved())throw std::invalid_argument("StringUnary requires resolved children");
    const auto check=c::ExpectsInputTypes::check_input_data_types(c::Expression::Children(expression->children().begin(), expression->children().end()),expression->input_types());if(check.is_failure())throw std::invalid_argument(check.message);
    std::vector<c::AnnotatedType> arguments{{expression->child()->data_type(),expression->child()->type_annotations()}};
    auto native=bind_template(connection,expression->kind(),arguments);
    return expression->with_native_definition(c::NodeFactory<Definition>::make(access, expression->kind(),arguments,snapshot_native_expression(connection,*native),default_collation(connection),introduces_null(*native),native->PropagatesNullValues()));
}
template<class Node>
d::unique_ptr<d::Expression> restore_node(d::Connection &connection,const Node &expression){
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const Definition *>(expression.function().operator->()):nullptr;
    if(!definition)throw std::invalid_argument("StringUnary requires a valid native definition provider");return definition->restore(connection);
}
execution::PlanningBorrow<const c::Length> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Length> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Length &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::BitLength> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::BitLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::BitLength &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::OctetLength> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::OctetLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::OctetLength &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::Ascii> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Ascii> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Ascii &expression){return restore_node(connection,expression);}
execution::PlanningBorrow<const c::Chr> bind_native_string_unary(d::Connection &connection,const execution::PlanningBorrow<const c::Chr> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Chr &expression){return restore_node(connection,expression);}
} // namespace lemo
