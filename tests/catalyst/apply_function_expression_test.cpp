#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst; namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
// Function metadata only; no callable computation/evaluator is implemented.
class MetadataFunction final : public c::NativeScalarFunction {
public:
    MetadataFunction(size_t arity,bool deterministic=true,bool nullable=false)
        : arguments_(arity,c::AnnotatedType(d::LogicalType::INTEGER)),deterministic_(deterministic),nullable_(nullable) {}
    std::vector<c::AnnotatedType> input_types() const override{return arguments_;}
    const c::AnnotatedType &result_type() const override{return result_;}
    const std::string &debug_name() const override{return name_;}
    bool result_nullable() const override{return nullable_;}
    bool deterministic() const override{return deterministic_;}
    bool throwable() const override{return true;}
    bool equals(const c::NativeScalarFunction &other) const override{return this==&other;}
    size_t hash_code() const override{return std::hash<const void *>{}(this);}
private:
    std::vector<c::AnnotatedType> arguments_;
    const c::AnnotatedType result_{d::LogicalType::INTEGER};
    const std::string name_="metadata_function";
    bool deterministic_,nullable_;
};
void run(){
    const auto literal=std::make_shared<c::Literal>(d::Value::INTEGER(1));
    const auto binary=std::make_shared<MetadataFunction>(2);
    auto expression=std::make_shared<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,literal});
    check(expression->resolved() && expression->foldable() && expression->deterministic() && !expression->nullable() && expression->throwable(),
        "declaration facts compose with all arguments; throwable does not prohibit source foldability");
    auto same=std::dynamic_pointer_cast<const c::ApplyFunctionExpression>(expression->clone());
    check(same->function()==binary && same->fast_equals(*expression) && same->hash_code()==expression->hash_code(),
        "copy preserves function identity and structural hash");
    auto unrelated=std::make_shared<c::ApplyFunctionExpression>(std::make_shared<MetadataFunction>(2),expression->children());
    check(!expression->semantic_equals(*unrelated),"function name and signature alone do not define implementation identity");
    const auto volatile_function=std::make_shared<MetadataFunction>(0,false,true);
    const auto volatile_call=std::make_shared<c::ApplyFunctionExpression>(volatile_function,c::Expression::Children{});
    check(volatile_call->resolved() && !volatile_call->deterministic() && !volatile_call->foldable() && volatile_call->nullable(),
        "nullary function owns volatility and NULL declaration");
    auto outer=std::make_shared<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,volatile_call});
    check(!outer->deterministic() && !outer->foldable(),"non-deterministic argument propagates into deterministic function");
    const auto attribute=std::make_shared<c::AttributeReference>("value",d::LogicalType::INTEGER);
    auto input=std::make_shared<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,attribute});
    check(input->resolved() && input->deterministic() && !input->foldable(),"input-dependent scalar is not a constant");
    auto wrong=std::make_shared<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal});
    check(!wrong->resolved(),"arity change requires binding again");
}
}
int main(){try{run();std::cout<<"ApplyFunctionExpression contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
