#include "gtest_runner.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"

namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args &&...args) {
    auto access=CurrentAccess::get();
    return NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
TEST(CaseKeyWhenContract, NativeEqualityPreservesOrderedBranchesAndOptionalElse) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto key=make<AttributeReference>("key",duckdb::LogicalType::INTEGER,true);
        auto first=make<Literal>(duckdb::Value::INTEGER(1)), second=make<Literal>(duckdb::Value::INTEGER(2));
        auto one=make<Literal>(duckdb::Value("one")), two=make<Literal>(duckdb::Value("two"));
        auto otherwise=make<Literal>(duckdb::Value("other"));
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({key}));
        unsigned calls=0;
        // CaseKeyWhen consumes the callback synchronously, never stores it.
        const CaseKeyWhen::EqualityFactory bind=[&](const Expression::Ptr &left,const Expression::Ptr &right) {
            ++calls; return access.cast<const EqualTo>(compiler.bind_equality(make<EqualTo>(left,right)));
        };
        auto result=CaseKeyWhen::apply(key,{first,one,second,two,otherwise},bind);
        ASSERT_EQ(result->branches().size(),2u); EXPECT_EQ(calls,2u);
        const std::vector<Expression::Ptr> keys{first,second}, values{one,two};
        for (size_t i=0;i<2;++i) {
            auto equality=access.cast<const EqualTo>(result->branches()[i].first); ASSERT_TRUE(equality);
            EXPECT_EQ(equality->left(),key); EXPECT_EQ(equality->right(),keys[i]);
            EXPECT_TRUE(equality->binding_matches_input()); EXPECT_EQ(result->branches()[i].second,values[i]);
        }
        EXPECT_EQ(result->else_value(),otherwise); EXPECT_TRUE(result->resolved());
        auto even=CaseKeyWhen::apply(key,{first,one,second,two},bind);
        EXPECT_FALSE(even->else_value()); EXPECT_EQ(even->branches().size(),2u); EXPECT_EQ(calls,4u);
        auto empty=CaseKeyWhen::apply(key,{},{}); EXPECT_TRUE(empty->branches().empty());
        auto only_else=CaseKeyWhen::apply(key,{otherwise},{});
        EXPECT_TRUE(only_else->branches().empty()); EXPECT_EQ(only_else->else_value(),otherwise);
    });
}
TEST(CaseKeyWhenContract, NullKeyOrBranchRejectsBeforeCallingNativeBinder) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        auto key=make<Literal>(duckdb::Value::INTEGER(1)); unsigned calls=0;
        const CaseKeyWhen::EqualityFactory tripwire=[&](const auto &,const auto &) -> PlanningBorrow<const EqualTo> {
            ++calls; throw std::logic_error("unexpected equality binding");
        };
        EXPECT_THROW(CaseKeyWhen::apply({}, {key,key},tripwire),std::invalid_argument);
        for (const auto &branches : std::vector<Expression::Children>{{{},key},{key,{}},{key,key,{}}})
            EXPECT_THROW(CaseKeyWhen::apply(key,branches,tripwire),std::invalid_argument);
        EXPECT_EQ(calls,0u);
    });
}
TEST(CaseKeyWhenContract, MissingNullUnboundAndChangedOperandBindingsRefuse) {
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &access) {
        auto key=make<Literal>(duckdb::Value::INTEGER(1)), match=make<Literal>(duckdb::Value::INTEGER(2));
        lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
        EXPECT_THROW(CaseKeyWhen::apply(key,{match,key},{}),std::logic_error);
        const std::vector<CaseKeyWhen::EqualityFactory> invalid{
            [](const auto &,const auto &) { return PlanningBorrow<const EqualTo>{}; },
            [](const auto &left,const auto &right) { return make<EqualTo>(left,right); },
            [&](const auto &left,const auto &right) {
                return access.cast<const EqualTo>(compiler.bind_equality(make<EqualTo>(right,left)));
            }};
        for (const auto &bind : invalid) {
            try { (void)CaseKeyWhen::apply(key,{match,key},bind); FAIL() << "invalid native equality accepted"; }
            catch (const std::logic_error &error) {
                EXPECT_STREQ(error.what(),"CaseKeyWhen received invalid native equality binding");
            }
        }
    });
}
} // namespace
int main(int argc,char **argv) {
    lemo::test::initialize_googletest(argc,argv);
    return RUN_ALL_TESTS();
}
