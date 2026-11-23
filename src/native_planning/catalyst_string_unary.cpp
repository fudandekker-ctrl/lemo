#include "cspark/native_planning/catalyst_string_unary.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace cspark {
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
public:
    Definition(c::StringUnaryKind kind,std::vector<c::AnnotatedType> arguments,NativeExpressionSnapshot snapshot,std::string collation,bool nullable,bool null_intolerant)
        :kind_(kind),arguments_(std::move(arguments)),result_(snapshot.properties.type),snapshot_(std::move(snapshot)),collation_(std::move(collation)),nullable_(nullable),null_intolerant_(null_intolerant),name_(name(kind)){}
    c::StringUnaryKind kind()const override{return kind_;}
    std::vector<c::AnnotatedType> input_types()const override{return arguments_;}
    const c::AnnotatedType &result_type()const override{return result_;}
    const std::string &debug_name()const override{return name_;}
    bool result_nullable()const override{return nullable_;}bool null_intolerant()const override{return null_intolerant_;}
    bool deterministic()const override{return snapshot_.properties.consistent&&!snapshot_.properties.volatile_expression;}bool throwable()const override{return snapshot_.properties.can_throw;}
    bool equals(const c::NativeScalarFunction &other)const override{
        const auto *definition=dynamic_cast<const Definition *>(&other);return definition&&kind_==definition->kind_&&arguments_==definition->arguments_&&collation_==definition->collation_&&nullable_==definition->nullable_&&null_intolerant_==definition->null_intolerant_&&same_snapshot(snapshot_,definition->snapshot_);
    }
    size_t hash_code()const override{return std::hash<std::string>{}(snapshot_.payload)^std::hash<std::string>{}(collation_)^(static_cast<size_t>(kind_)<<3);}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        if(default_collation(connection)!=collation_)throw std::invalid_argument("StringUnary default collation environment changed");
        auto current=bind_template(connection,kind_,arguments_);if(introduces_null(*current)!=nullable_ || current->PropagatesNullValues()!=null_intolerant_ || !same_snapshot(snapshot_,snapshot_native_expression(connection,*current)))throw std::invalid_argument("StringUnary native binding environment changed");
        auto restored=restore_native_expression(connection,snapshot_);if(!same_kernels(*current,*restored))throw std::invalid_argument("StringUnary native kernel changed");return restored;
    }
private:
    const c::StringUnaryKind kind_;const std::vector<c::AnnotatedType> arguments_;const c::AnnotatedType result_;const NativeExpressionSnapshot snapshot_;
    const std::string collation_;const bool nullable_,null_intolerant_;const std::string name_;
};
}
template<class Node>
std::shared_ptr<const Node> bind_node(d::Connection &connection,const std::shared_ptr<const Node> &expression){
    if(!expression || !expression->children_resolved())throw std::invalid_argument("StringUnary requires resolved children");
    const auto check=c::ExpectsInputTypes::check_input_data_types(expression->children(),expression->input_types());if(check.is_failure())throw std::invalid_argument(check.message);
    std::vector<c::AnnotatedType> arguments{{expression->child()->data_type(),expression->child()->type_annotations()}};
    auto native=bind_template(connection,expression->kind(),arguments);
    return expression->with_native_definition(std::make_shared<Definition>(expression->kind(),arguments,snapshot_native_expression(connection,*native),default_collation(connection),introduces_null(*native),native->PropagatesNullValues()));
}
template<class Node>
d::unique_ptr<d::Expression> restore_node(d::Connection &connection,const Node &expression){
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const Definition *>(expression.function().get()):nullptr;
    if(!definition)throw std::invalid_argument("StringUnary requires a valid native definition provider");return definition->restore(connection);
}
std::shared_ptr<const c::Length> bind_native_string_unary(d::Connection &connection,const std::shared_ptr<const c::Length> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Length &expression){return restore_node(connection,expression);}
std::shared_ptr<const c::BitLength> bind_native_string_unary(d::Connection &connection,const std::shared_ptr<const c::BitLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::BitLength &expression){return restore_node(connection,expression);}
std::shared_ptr<const c::OctetLength> bind_native_string_unary(d::Connection &connection,const std::shared_ptr<const c::OctetLength> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::OctetLength &expression){return restore_node(connection,expression);}
std::shared_ptr<const c::Ascii> bind_native_string_unary(d::Connection &connection,const std::shared_ptr<const c::Ascii> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Ascii &expression){return restore_node(connection,expression);}
std::shared_ptr<const c::Chr> bind_native_string_unary(d::Connection &connection,const std::shared_ptr<const c::Chr> &expression){return bind_node(connection,expression);}
d::unique_ptr<d::Expression> restore_native_string_unary(d::Connection &connection,const c::Chr &expression){return restore_node(connection,expression);}
} // namespace cspark
