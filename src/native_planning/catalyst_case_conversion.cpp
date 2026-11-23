#include "cspark/native_planning/catalyst_case_conversion.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/storage/statistics/base_statistics.hpp>
#include <duckdb/storage/statistics/string_stats.hpp>
namespace cspark {
namespace c=catalyst;namespace d=duckdb;
namespace {
const char *name(c::CaseConversionKind kind){return kind==c::CaseConversionKind::Upper?"upper":"lower";}
d::unique_ptr<d::Expression> bind_template(d::Connection &connection,c::CaseConversionKind kind,const c::AnnotatedType &argument){
    d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    return bind_native_scalar(connection,"main",name(kind),std::move(arguments));
}
bool builtin(const d::Expression &expression,c::CaseConversionKind kind,const c::AnnotatedType &argument){
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(&expression);
    if(!function || function->GetChildren().size()!=1 || function->BindInfo())return false;
    const auto *reference=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get());
    const auto expected=kind==c::CaseConversionKind::Upper?d::UpperFun::GetFunction():d::LowerFun::GetFunction();
    return reference && reference->Index()==0 && reference->GetReturnType().EqualsIncludingCollation(argument.native_type) &&
        function->Function().GetCallbacks()==expected.GetCallbacks() && function->Function().GetProperties()==expected.GetProperties();
}
bool same_snapshot(const NativeExpressionSnapshot &a,const NativeExpressionSnapshot &b){
    return a.version==b.version && a.build==b.build && a.payload==b.payload && a.dialect_compatibility_mode==b.dialect_compatibility_mode &&
        a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable==b.properties.foldable && a.properties.consistent==b.properties.consistent &&
        a.properties.volatile_expression==b.properties.volatile_expression && a.properties.can_throw==b.properties.can_throw;
}
class Definition final:public c::NativeCaseConversionDefinition{
public:
    Definition(c::CaseConversionKind kind,c::AnnotatedType argument,NativeExpressionSnapshot snapshot,bool fixed,bool null_intolerant)
        :kind_(kind),argument_(std::move(argument)),result_{snapshot.properties.type,snapshot.properties.type.EqualsIncludingCollation(argument_.native_type)?argument_.annotations:nullptr},
        snapshot_(std::move(snapshot)),fixed_(fixed),null_intolerant_(null_intolerant),name_(name(kind)){}
    c::CaseConversionKind kind()const override{return kind_;}
    std::vector<c::AnnotatedType> input_types()const override{return {argument_};}
    const c::AnnotatedType &result_type()const override{return result_;}
    const std::string &debug_name()const override{return name_;}
    bool deterministic()const override{return snapshot_.properties.consistent&&!snapshot_.properties.volatile_expression;}
    bool throwable()const override{return snapshot_.properties.can_throw;}
    bool null_intolerant()const override{return null_intolerant_;}
    bool preserves_non_null()const override{return fixed_;}
    bool fixed()const{return fixed_;}
    const c::AnnotatedType &argument()const{return argument_;}
    bool equals(const c::NativeScalarFunction &other)const override{
        const auto *node=dynamic_cast<const Definition *>(&other);
        return node&&kind_==node->kind_&&argument_==node->argument_&&result_==node->result_&&fixed_==node->fixed_&&null_intolerant_==node->null_intolerant_&&same_snapshot(snapshot_,node->snapshot_);
    }
    size_t hash_code()const override{return std::hash<std::string>{}(snapshot_.payload)^static_cast<size_t>(kind_);}
    d::unique_ptr<d::Expression> restore(d::Connection &connection)const{
        auto current=bind_template(connection,kind_,argument_);
        if(builtin(*current,kind_,argument_)!=fixed_ || current->PropagatesNullValues()!=null_intolerant_ || !same_snapshot(snapshot_native_expression(connection,*current),snapshot_))
            throw std::invalid_argument("Native case conversion binding environment changed; rebind the expression");
        return restore_native_expression(connection,snapshot_);
    }
private:
    const c::CaseConversionKind kind_;const c::AnnotatedType argument_,result_;const NativeExpressionSnapshot snapshot_;
    const bool fixed_,null_intolerant_;const std::string name_;
};
}
std::shared_ptr<const c::CaseConversionExpression> bind_native_case_conversion(d::Connection &connection,c::CaseConversionKind kind,c::Expression::Ptr child){
    if(!child||!child->resolved()||child->data_type().id()!=d::LogicalTypeId::VARCHAR)throw std::invalid_argument("Case conversion binding requires a resolved VARCHAR child");
    if(kind!=c::CaseConversionKind::Upper&&kind!=c::CaseConversionKind::Lower)throw std::invalid_argument("invalid case conversion kind");
    c::AnnotatedType argument{child->data_type(),child->type_annotations()};auto native=bind_template(connection,kind,argument);
    auto definition=std::make_shared<Definition>(kind,argument,snapshot_native_expression(connection,*native),builtin(*native,kind,argument),native->PropagatesNullValues());
    if(kind==c::CaseConversionKind::Upper)return std::make_shared<c::Upper>(child,definition);
    return std::make_shared<c::Lower>(child,definition);
}
d::unique_ptr<d::Expression> restore_native_case_conversion(d::Connection &connection,const c::CaseConversionExpression &expression){
    const auto *definition=dynamic_cast<const Definition *>(expression.function().get());
    if(!definition||!expression.binding_matches_input())throw std::invalid_argument("Case conversion requires a valid native definition provider");
    return definition->restore(connection);
}
bool can_collapse_native_case_conversion(const c::CaseConversionExpression &outer,const c::CaseConversionExpression &inner){
    const auto *a=dynamic_cast<const Definition *>(outer.function().get()),*b=dynamic_cast<const Definition *>(inner.function().get());
    if(!outer.binding_matches_input()||!inner.binding_matches_input()||!a||!b||!a->fixed()||!b->fixed()||!(a->argument()==a->result_type())||!(b->argument()==b->result_type()))return false;
    if(outer.kind()==inner.kind())return true;
    const auto *literal=dynamic_cast<const c::Literal *>(inner.child().get());
    if(!literal)return false;
    if(literal->value().IsNull())return true;
    const auto stats=d::BaseStatistics::FromConstant(literal->value());
    return !d::StringStats::CanContainUnicode(stats);
}
} // namespace cspark
