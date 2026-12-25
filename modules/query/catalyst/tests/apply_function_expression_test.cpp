#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
namespace c=lemo::catalyst; namespace d=duckdb;
using Access=lemo::execution::PlanningOwnerAccess;
using lemo::test::planning_node;
using lemo::test::planning_cast;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
// Function metadata only; no callable computation/evaluator is implemented.
class MetadataFunction final : public c::NativeScalarFunction {
    using ArgumentTypes=std::vector<c::QualifiedNative<c::AnnotatedType>>;
    using Fields=c::PlanningFields<ArgumentTypes,c::QualifiedNative<c::AnnotatedType>,std::string,bool,bool,bool>;
    struct GCArgs { Fields fields; };
    friend struct lemo::catalyst::NodeFactory<MetadataFunction>;
    static GCArgs prepare(Access &,size_t arity,bool deterministic=true,bool nullable=false,bool allows_folding=true) {
        ArgumentTypes arguments;arguments.reserve(arity);
        for(size_t i=0;i<arity;++i) arguments.push_back(c::qualify_native(c::AnnotatedType(d::LogicalType::INTEGER)));
        auto result=c::qualify_native(c::AnnotatedType(d::LogicalType::INTEGER));
        return {Fields(std::make_tuple(std::move(arguments),std::move(result),std::string("metadata_function"),deterministic,nullable,allows_folding))};
    }
public:
    MetadataFunction(Access &access,GCArgs &&args) noexcept : NativeScalarFunction(access),fields_(std::move(args.fields)) {}
    std::vector<c::AnnotatedType> input_types() const override {
        std::vector<c::AnnotatedType> result;result.reserve(fields_.get<0>().size());
        for(const auto &argument:fields_.get<0>()) result.push_back(argument.get());
        return result;
    }
    const c::AnnotatedType &result_type() const override{return fields_.get<1>().get();}
    const std::string &debug_name() const override{return fields_.get<2>();}
    bool result_nullable() const override{return fields_.get<4>();}
    bool deterministic() const override{return fields_.get<3>();}
    bool throwable() const override{return true;}
    bool allows_constant_folding() const override{return fields_.get<5>();}
    bool equals(const c::NativeScalarFunction &other) const override{return this==&other;}
    size_t hash_code() const override{return std::hash<const void *>{}(this);}
    void Trace(cppgc::Visitor *visitor) const override { NativeScalarFunction::Trace(visitor);fields_.Trace(visitor); }
private:
    Fields fields_;
};
void run(){
    const auto literal=planning_node<c::Literal>(d::Value::INTEGER(1));
    const auto binary=planning_node<MetadataFunction>(2);
    auto expression=planning_node<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,literal});
    check(expression->resolved() && expression->foldable() && expression->deterministic() && !expression->nullable() && expression->throwable(),
        "declaration facts compose with all arguments; throwable does not prohibit source foldability");
    auto same=planning_cast<const c::ApplyFunctionExpression>(expression->clone());
    check(same->function()==binary && same->fast_equals(*expression) && same->hash_code()==expression->hash_code(),
        "copy preserves function identity and structural hash");
    auto unrelated=planning_node<c::ApplyFunctionExpression>(planning_node<MetadataFunction>(2),c::Expression::Children(expression->children().begin(),expression->children().end()));
    check(!expression->semantic_equals(*unrelated),"function name and signature alone do not define implementation identity");
    const auto volatile_function=planning_node<MetadataFunction>(0,false,true);
    const auto volatile_call=planning_node<c::ApplyFunctionExpression>(volatile_function,c::Expression::Children{});
    check(volatile_call->resolved() && !volatile_call->deterministic() && !volatile_call->foldable() && volatile_call->nullable(),
        "nullary function owns volatility and NULL declaration");
    auto outer=planning_node<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,volatile_call});
    check(!outer->deterministic() && !outer->foldable(),"non-deterministic argument propagates into deterministic function");
    const auto attribute=planning_node<c::AttributeReference>("value",d::LogicalType::INTEGER);
    auto input=planning_node<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal,attribute});
    check(input->resolved() && input->deterministic() && !input->foldable(),"input-dependent scalar is not a constant");
    auto wrong=planning_node<c::ApplyFunctionExpression>(binary,c::Expression::Children{literal});
    check(!wrong->resolved(),"arity change requires binding again");
}
}

TEST(CatalystApplyFunction, DefinitionCanDisableConstantFolding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &) {
        auto literal = planning_node<c::Literal>(d::Value::INTEGER(1));
        auto function = planning_node<MetadataFunction>(1, true, false, false);
        auto expression = planning_node<c::ApplyFunctionExpression>(function, c::Expression::Children{literal});
        ASSERT_TRUE(expression->resolved() && expression->deterministic());
        EXPECT_TRUE(!expression->foldable() && !expression->null_intolerant());
        EXPECT_TRUE(!expression->clone()->foldable());
        auto parent = planning_node<c::ApplyFunctionExpression>(planning_node<MetadataFunction>(1),
            c::Expression::Children{expression});
        EXPECT_TRUE(parent->deterministic() && !parent->foldable());
    });
    host.close();
}

TEST(CatalystApplyFunction, SourceBodyAndNativeEvaluation) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](Access &){run();});
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
