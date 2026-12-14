#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/plans/logical/query_plan_constraints.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <atomic>
#include <thread>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using Ptr = c::Expression::Ptr;
using lemo::test::planning_node;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &error) { if(std::string(error.what()).find(text)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected rejection: "+text);
}
class Fixture final:public lemo::execution::PlanningHeapObject,public c::QueryPlanConstraints<Fixture> {
    using Output=c::FieldCodec<std::vector<c::AttributePtr>>::Stored;
    using Valid=c::FieldCodec<c::ExpressionSet>::Stored;
    struct GCArgs{std::tuple<Output,Valid> fields;};friend struct c::NodeFactory<Fixture>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,std::vector<c::AttributePtr> output,c::ExpressionSet valid){return {{c::FieldCodec<std::vector<c::AttributePtr>>::store(access,std::move(output)),c::FieldCodec<c::ExpressionSet>::store(access,std::move(valid))}};}
public:
    Fixture(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    std::vector<c::AttributePtr> output()const{if(fail_output.exchange(false))throw std::runtime_error("fixture output failure");auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>());}
    c::AttributeSet output_set()const{const auto values=output();return c::AttributeSet::from_expressions(std::vector<Ptr>(values.begin(),values.end()));}
    c::ExpressionSet supplied_constraints()const{auto access=c::CurrentAccess::get();return c::FieldRead<Valid>::read(access,fields_.get<1>());}
    mutable std::atomic<int> calls{0};
    mutable std::atomic<bool> fail{false},fail_output{false};
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);c::QueryPlanConstraints<Fixture>::Trace(visitor);fields_.Trace(visitor);}
protected:
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions &)const override{++calls;if(fail.exchange(false))throw std::runtime_error("fixture inference failure");auto access=c::CurrentAccess::get();return c::FieldRead<Valid>::read(access,fields_.get<1>());}
private:c::PlanningFields<Output,Valid> fields_;
};
class Unstable final : public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Ptr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic() const override { return false; }
    bool null_intolerant() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "UnstableFixture"; }
    std::string arg_string(int32_t f) const override { return child()->simple_string(f); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return planning_node<Unstable>(children.at(0)); }
};
class IntegralOperator final : public c::BinaryOperator {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<IntegralOperator>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Ptr l,Ptr r){return {capture_origin(),prepare_children(access,{l,r})};}
public:
    IntegralOperator(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:BinaryOperator(access,std::move(args.origin),std::move(args.children)){}
    c::NativeInputType input_type() const override { return c::NativeInputType::integral(); }
    std::string symbol() const override { return "+"; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "IntegralOperatorFixture"; }
    std::string arg_string(int32_t) const override { return symbol(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return planning_node<IntegralOperator>(children.at(0),children.at(1)); }
};
void equality_and_inference() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    lemo::CatalystExpressionCompiler binder(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto a=planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b=planning_node<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto z=planning_node<c::AttributeReference>("z",d::LogicalType::INTEGER);
    auto five=planning_node<c::Literal>(d::Value::INTEGER(5));
    auto eq=[&](Ptr l,Ptr r){return binder.bind_equality(planning_node<c::EqualTo>(std::move(l),std::move(r)));};
    auto ns=[&](Ptr l,Ptr r){return binder.bind_equality(planning_node<c::EqualNullSafe>(std::move(l),std::move(r)));};
    auto different=planning_node<IntegralOperator>(c::Literal::true_literal(),five), wrong=planning_node<IntegralOperator>(c::Literal::true_literal(),c::Literal::false_literal()),valid=planning_node<IntegralOperator>(five,five);
    check(different->check_input_data_types().message=="BINARY_OP_DIFF_TYPES" && wrong->check_input_data_types().message=="BINARY_OP_WRONG_TYPE" &&
        valid->check_input_data_types().is_success() && valid->input_types().size()==2,"BinaryOperator checks same type before allowed type and exposes paired requirements");
    auto raw=planning_node<c::EqualTo>(a,b);
    check(dynamic_cast<const c::BinaryOperator *>(&*raw) && !raw->resolved() && !raw->null_intolerant(),"unbound equality does not invent native type/NULL facts");
    auto ab=eq(a,b),a5=eq(a,five),b5=eq(b,five);
    check(ab->resolved() && ab->null_intolerant() && ab->nullable() && ab->supports_constraint_substitution(),"native integer equality facts");
    check(!ns(a,b)->nullable() && !ns(a,b)->null_intolerant(),"NULL-safe equality does not imply non-NULL inputs");
    check(ab->semantic_equals(*eq(b,a)) && ab->semantic_hash()==eq(b,a)->semantic_hash(),"equality canonicalization follows strict child hash order");
    check(ab->clone()->fast_equals(*ab) && ab->clone()->hash_code()==ab->hash_code(),"comparison clone/hash preserve binding");
    auto invalid=ab->with_new_children({a,planning_node<c::Literal>(d::Value::BIGINT(5))});
    check(!invalid->resolved(),"operand type changes invalidate old comparison binding");
    rejects([&]{binder.bind_equality(planning_node<c::EqualTo>(a,planning_node<c::Literal>(d::Value::BIGINT(5))));},"identically typed");
    auto inferred=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ab,a5,planning_node<c::IsNotNull>(a),ns(a,b)}));
    check(inferred==c::ExpressionSet({b5}),"bidirectional attribute substitution excludes IsNotNull and reflexive NULL-safe equality");
    auto one_pass=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ab,eq(b,z),a5}));
    check(one_pass.contains(b5) && !one_pass.contains(eq(z,five)),"helper performs one source pass, not an invented transitive fixed point");
    check(c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ns(a,b),a5})).empty(),"NULL-safe equality alone does not drive source inference");
    auto small=planning_node<c::AttributeReference>("small",d::LogicalType::SMALLINT);
    auto wide=planning_node<c::AttributeReference>("wide",d::LogicalType::BIGINT);
    auto cast=binder.bind_cast(planning_node<c::Cast>(small,d::LogicalType::BIGINT));
    auto five64=planning_node<c::Literal>(d::Value::BIGINT(5));
    for(bool reverse:{false,true}) {
        auto key=reverse?eq(wide,cast):eq(cast,wide);
        auto found=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({key,eq(wide,five64)}));
        check(found==c::ExpressionSet({eq(cast,five64)}),"cast-of-attribute substitution is one-way in either equality orientation");
    }
    auto not_null=c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({ab}),{});
    check(not_null==c::ExpressionSet({planning_node<c::IsNotNull>(a),planning_node<c::IsNotNull>(b)}),"standard equality implies nonnull operands");
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({ns(a,b)}),{}).empty(),"NULL-safe equality yields no false nonnull proof");
    auto nested_check=planning_node<c::IsNotNull>(planning_node<c::IsNotNull>(a));
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({nested_check}),{}).empty(),"IsNotNull(IsNotNull(a)) does not imply IsNotNull(a)");
    auto required=b->with_nullability(false);
    check(c::ConstraintHelper::construct_is_not_null_constraints({}, {required})==c::ExpressionSet({planning_node<c::IsNotNull>(required)}),"nonnullable output annotation supplies a proof");
    auto s=planning_node<c::AttributeReference>("s",d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}}));
    auto field=planning_node<c::GetStructField>(s,0);
    auto field_check=planning_node<c::IsNotNull>(field);
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({field_check}),{}).empty(),"extract-only scan keeps the field rather than incorrectly strengthening to the parent");
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({eq(field,five)}),{})==
        c::ExpressionSet({field_check}),"nested field predicate infers only the extract-specific nonnull condition");
    auto l=planning_node<c::AttributeReference>("l",d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto index=planning_node<c::AttributeReference>("i",d::LogicalType::INTEGER);
    auto item=planning_node<c::GetArrayItem>(l,index,false);
    auto item_check=planning_node<c::IsNotNull>(item);
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({item_check}),{})==
        c::ExpressionSet({planning_node<c::IsNotNull>(l),planning_node<c::IsNotNull>(index)}),"ordinary index is scanned through, not treated as extract-only nested field");
    auto records=planning_node<c::AttributeReference>("records",d::LogicalType::LIST(s->data_type()));
    auto fields=planning_node<c::GetArrayStructFields>(records,c::StructField{"n",d::LogicalType::INTEGER,true,{}},0,1,true);
    auto list_literal=planning_node<c::Literal>(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(5)}));
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({eq(fields,list_literal)}),{})==
        c::ExpressionSet({planning_node<c::IsNotNull>(fields)}),"array struct field is retained as an extract-only proof");
    // Execute the newly inferred condition against rows selected by the source
    // conditions, including duplicate rows and rejected NULL/mismatch inputs.
    auto selected=connection.Query("SELECT a,b FROM (VALUES (5,5),(5,5),(5,NULL),(NULL,NULL),(6,6),(5,6)) t(a,b) WHERE a=b AND a=5");
    check(!selected->HasError(),"constraint soundness fixture");
    auto selected_rows=selected->Fetch();check(selected_rows && selected_rows->size()==2,"source predicate keeps duplicate qualifying rows");
    lemo::CatalystExpressionCompiler row_compiler(connection,c::AttributeSeq({a,b}));
    auto derived_native=row_compiler.compile(inferred.iterator().at(0));
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*derived_native);d::Vector out(d::LogicalType::BOOLEAN);
        executor.ExecuteExpression(*selected_rows,out);
        for(d::idx_t i=0;i<selected_rows->size();++i)check(!out.GetValue(i).IsNull() && out.GetValue(i).GetValue<bool>(),"derived condition is true for every source-selected row");});
    auto filtered=planning_node<Fixture>(std::vector<c::AttributePtr>{a},c::ExpressionSet({ab,a5,c::Literal::true_literal(),planning_node<Unstable>(a)}));
    check(filtered->constraints({})==c::ExpressionSet({a5,planning_node<c::IsNotNull>(a)}),"constraints filter constants, outside-output references and nondeterminism after inference");
    check(filtered->calls==1 && filtered->constraints({false})==filtered->constraints({true}) && filtered->calls==1,"first successful lazy options snapshot owns the cache");
    auto disabled=planning_node<Fixture>(std::vector<c::AttributePtr>{a},c::ExpressionSet({a5}));
    check(disabled->constraints({false}).empty() && disabled->constraints({true}).empty() && disabled->calls==0,"disabled lazy value skips inference and remains disabled");
    auto retry=planning_node<Fixture>(std::vector<c::AttributePtr>{a},c::ExpressionSet({a5}));retry->fail=true;
    rejects([&]{retry->constraints({});},"fixture inference failure");
    check(retry->constraints({})==c::ExpressionSet({a5,planning_node<c::IsNotNull>(a)}) && retry->calls==2,"failed lazy publication retries");
    auto output_retry=planning_node<Fixture>(std::vector<c::AttributePtr>{a},c::ExpressionSet({a5}));output_retry->fail_output=true;
    rejects([&]{output_retry->constraints({});},"fixture output failure");
    check(output_retry->constraints({})==c::ExpressionSet({a5,planning_node<c::IsNotNull>(a)}) && output_retry->calls==1,"validConstraints lazy success survives failure later in constraints computation");

}
void concurrent_constraints(){
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const Fixture> shared;
    host.invoke([&](c::PlanningOwnerAccess &access){
        d::DuckDB database(nullptr);d::Connection connection(database);
        auto a=planning_node<c::AttributeReference>("a",d::LogicalType::INTEGER);
        lemo::CatalystExpressionCompiler binder(connection,c::AttributeSeq({a}));
        auto a5=binder.bind_equality(planning_node<c::EqualTo>(a,planning_node<c::Literal>(d::Value::INTEGER(5))));
        shared=access.export_root(planning_node<Fixture>(std::vector<c::AttributePtr>{a},c::ExpressionSet({a5})));
    });
    std::atomic<int> good{0};std::vector<std::thread> threads;
    for(int i=0;i<12;++i)threads.emplace_back([&]{if(host.invoke([&](c::PlanningOwnerAccess &access){auto fixture=access.borrow(shared);
        const auto supplied=fixture->supplied_constraints().iterator();
        const auto output=fixture->output();
        return fixture->constraints({})==c::ExpressionSet({supplied.at(0),planning_node<c::IsNotNull>(output.at(0))});}))++good;});
    for(auto &thread:threads)thread.join();
    const auto calls=host.invoke([&](c::PlanningOwnerAccess &access){return access.borrow(shared)->calls.load();});
    check(good==12 && calls==1,"all reader threads receive the complete supplied equality and inferred nonnull set once");
    shared.reset();host.collect();host.close();
}
void native_equality() {
    d::DuckDB database(nullptr);d::Connection connection(database);
    const std::vector<std::string> pairs{
        "VALUES (1::INTEGER,1::INTEGER),(1,2),(NULL,1),(1,NULL),(NULL,NULL)",
        "VALUES ('A'::VARCHAR,'a'::VARCHAR),(NULL,'a'),(NULL,NULL)",
        "VALUES ('NaN'::DOUBLE,'NaN'::DOUBLE),(0.0::DOUBLE,-0.0::DOUBLE),(1.0,NULL)",
        "VALUES ([1,NULL]::INTEGER[],[1,NULL]::INTEGER[]),([1,2],[1,3]),(NULL,NULL)",
        "VALUES ({'n':1,'s':NULL::VARCHAR},{'n':1,'s':NULL::VARCHAR}),(NULL,NULL)",
        "VALUES (MAP([1],['a']),MAP([1],['a'])),(MAP([1],['a']),MAP([1],['b']))"
    };
    for(const auto &values:pairs) {
        auto result=connection.Query("SELECT l,r,l=r,l IS NOT DISTINCT FROM r FROM ("+values+") t(l,r)");
        check(!result->HasError(),"native equality fixture");auto batch=result->Fetch();
        auto l=planning_node<c::AttributeReference>("l",batch->data[0].GetType());
        auto r=planning_node<c::AttributeReference>("r",batch->data[1].GetType());
        lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
        d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{l->data_type(),r->data_type()});rows.SetChildCardinality(batch->size());
        for(d::idx_t i=0;i<batch->size();++i){rows.data[0].SetValue(i,batch->GetValue(0,i));rows.data[1].SetValue(i,batch->GetValue(1,i));}
        for(bool null_safe:{false,true}) {
            c::PlanningBorrow<const c::BinaryComparison> description=null_safe?c::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualNullSafe>(l,r)):
                c::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(l,r));
            auto bound=compiler.bind_equality(description);auto native=compiler.compile(bound);
            connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::BOOLEAN);executor.ExecuteExpression(rows,out);
                for(d::idx_t i=0;i<batch->size();++i)check(d::Value::NotDistinctFrom(out.GetValue(i),batch->GetValue(null_safe?3:2,i)),"native equality result agrees with SQL for scalar/nested/NaN/NULL values");});
        }
    }
    auto collated=d::LogicalType::VARCHAR_COLLATION("nocase");
    auto l=planning_node<c::AttributeReference>("l",collated),r=planning_node<c::AttributeReference>("r",collated);
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
    auto eq=compiler.bind_equality(planning_node<c::EqualTo>(l,r));
    auto native=compiler.compile(eq);
    check(!eq->supports_constraint_substitution(),"collation equality is executable but does not prove arbitrary value substitution");
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{collated,collated});rows.SetChildCardinality(1);
    rows.data[0].SetValue(0,d::Value("A"));rows.data[1].SetValue(0,d::Value("a"));
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::BOOLEAN);executor.ExecuteExpression(rows,out);check(out.GetValue(0).GetValue<bool>(),"native PushCollation applies to equality operands");});
    auto counterexample=connection.Query("SELECT 'A' COLLATE nocase = 'a', encode('A') = encode('a'), 0.0::DOUBLE = '-0.0'::DOUBLE, signbit(0.0::DOUBLE) = signbit('-0.0'::DOUBLE)");
    check(!counterexample->HasError(),"substitution counterexample fixture");auto proof=counterexample->Fetch();
    check(proof->GetValue(0,0).GetValue<bool>() && !proof->GetValue(1,0).GetValue<bool>() && proof->GetValue(2,0).GetValue<bool>() && !proof->GetValue(3,0).GetValue<bool>(),"native collation/float equality does not imply identical results in every expression");
    check(c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({eq,planning_node<c::IsNull>(l)})).empty(),"unproved domains do not drive substitutions");
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{equality_and_inference();native_equality();});concurrent_constraints();std::cout<<"Equality and constraint composition passed\n";return 0;}
catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
