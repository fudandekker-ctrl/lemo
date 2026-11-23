#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/plans/logical/query_plan_constraints.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <atomic>
#include <thread>
#include <iostream>

namespace {
namespace c = cspark::catalyst;
namespace d = duckdb;
using Ptr = c::Expression::Ptr;
void check(bool condition, const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch(const std::exception &error) { if(std::string(error.what()).find(text)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected rejection: "+text);
}
class Fixture : public c::QueryPlanConstraints<Fixture> {
public:
    Fixture(std::vector<c::AttributePtr> output,c::ExpressionSet valid) : output_(std::move(output)),valid_(std::move(valid)) {}
    std::vector<c::AttributePtr> output() const { if(fail_output.exchange(false))throw std::runtime_error("fixture output failure");return output_; }
    c::AttributeSet output_set() const { return c::AttributeSet::from_expressions(std::vector<Ptr>(output_.begin(),output_.end())); }
    mutable std::atomic<int> calls{0};
    mutable std::atomic<bool> fail{false}, fail_output{false};
protected:
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions &) const override {
        ++calls;
        if(fail.exchange(false))throw std::runtime_error("fixture inference failure");
        return valid_;
    }
private:
    const std::vector<c::AttributePtr> output_;
    const c::ExpressionSet valid_;
};
class Unstable final : public c::UnaryExpression {
public:
    explicit Unstable(Ptr input) : UnaryExpression(std::move(input)) {}
    bool deterministic() const override { return false; }
    bool null_intolerant() const override { return true; }
    d::LogicalType data_type() const override { return d::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "UnstableFixture"; }
    std::string arg_string(size_t f) const override { return child()->simple_string(f); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<Unstable>(children.at(0)); }
};
class IntegralOperator final : public c::BinaryOperator {
public:
    IntegralOperator(Ptr l,Ptr r) : BinaryOperator(std::move(l),std::move(r)) {}
    c::NativeInputType input_type() const override { return c::NativeInputType::integral(); }
    std::string symbol() const override { return "+"; }
    d::LogicalType data_type() const override { return d::LogicalType::INTEGER; }
    std::string node_name() const override { return "IntegralOperatorFixture"; }
    std::string arg_string(size_t) const override { return symbol(); }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override { return std::make_shared<IntegralOperator>(children.at(0),children.at(1)); }
};
void equality_and_inference() {
    d::DuckDB database(nullptr); d::Connection connection(database);
    cspark::CatalystExpressionCompiler binder(connection,c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER);
    auto b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto z=std::make_shared<c::AttributeReference>("z",d::LogicalType::INTEGER);
    auto five=std::make_shared<c::Literal>(d::Value::INTEGER(5));
    auto eq=[&](Ptr l,Ptr r){return binder.bind_equality(std::make_shared<c::EqualTo>(std::move(l),std::move(r)));};
    auto ns=[&](Ptr l,Ptr r){return binder.bind_equality(std::make_shared<c::EqualNullSafe>(std::move(l),std::move(r)));};
    IntegralOperator different(c::Literal::true_literal(),five), wrong(c::Literal::true_literal(),c::Literal::false_literal()),valid(five,five);
    check(different.check_input_data_types().message=="BINARY_OP_DIFF_TYPES" && wrong.check_input_data_types().message=="BINARY_OP_WRONG_TYPE" &&
        valid.check_input_data_types().is_success() && valid.input_types().size()==2,"BinaryOperator checks same type before allowed type and exposes paired requirements");
    auto raw=std::make_shared<c::EqualTo>(a,b);
    check(dynamic_cast<const c::BinaryOperator *>(raw.get()) && !raw->resolved() && !raw->null_intolerant(),"unbound equality does not invent native type/NULL facts");
    auto ab=eq(a,b),a5=eq(a,five),b5=eq(b,five);
    check(ab->resolved() && ab->null_intolerant() && ab->nullable() && ab->supports_constraint_substitution(),"native integer equality facts");
    check(!ns(a,b)->nullable() && !ns(a,b)->null_intolerant(),"NULL-safe equality does not imply non-NULL inputs");
    check(ab->semantic_equals(*eq(b,a)) && ab->semantic_hash()==eq(b,a)->semantic_hash(),"equality canonicalization follows strict child hash order");
    check(ab->clone()->fast_equals(*ab) && ab->clone()->hash_code()==ab->hash_code(),"comparison clone/hash preserve binding");
    auto invalid=ab->with_new_children({a,std::make_shared<c::Literal>(d::Value::BIGINT(5))});
    check(!invalid->resolved(),"operand type changes invalidate old comparison binding");
    rejects([&]{binder.bind_equality(std::make_shared<c::EqualTo>(a,std::make_shared<c::Literal>(d::Value::BIGINT(5))));},"identically typed");
    auto inferred=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ab,a5,std::make_shared<c::IsNotNull>(a),ns(a,b)}));
    check(inferred==c::ExpressionSet({b5}),"bidirectional attribute substitution excludes IsNotNull and reflexive NULL-safe equality");
    auto one_pass=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ab,eq(b,z),a5}));
    check(one_pass.contains(b5) && !one_pass.contains(eq(z,five)),"helper performs one source pass, not an invented transitive fixed point");
    check(c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({ns(a,b),a5})).empty(),"NULL-safe equality alone does not drive source inference");
    auto small=std::make_shared<c::AttributeReference>("small",d::LogicalType::SMALLINT);
    auto wide=std::make_shared<c::AttributeReference>("wide",d::LogicalType::BIGINT);
    auto cast=binder.bind_cast(std::make_shared<c::Cast>(small,d::LogicalType::BIGINT));
    auto five64=std::make_shared<c::Literal>(d::Value::BIGINT(5));
    for(bool reverse:{false,true}) {
        auto key=reverse?eq(wide,cast):eq(cast,wide);
        auto found=c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({key,eq(wide,five64)}));
        check(found==c::ExpressionSet({eq(cast,five64)}),"cast-of-attribute substitution is one-way in either equality orientation");
    }
    auto not_null=c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({ab}),{});
    check(not_null==c::ExpressionSet({std::make_shared<c::IsNotNull>(a),std::make_shared<c::IsNotNull>(b)}),"standard equality implies nonnull operands");
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({ns(a,b)}),{}).empty(),"NULL-safe equality yields no false nonnull proof");
    auto nested_check=std::make_shared<c::IsNotNull>(std::make_shared<c::IsNotNull>(a));
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({nested_check}),{}).empty(),"IsNotNull(IsNotNull(a)) does not imply IsNotNull(a)");
    auto required=b->with_nullability(false);
    check(c::ConstraintHelper::construct_is_not_null_constraints({}, {required})==c::ExpressionSet({std::make_shared<c::IsNotNull>(required)}),"nonnullable output annotation supplies a proof");
    auto s=std::make_shared<c::AttributeReference>("s",d::LogicalType::STRUCT({{"n",d::LogicalType::INTEGER}}));
    auto field=std::make_shared<c::GetStructField>(s,0);
    auto field_check=std::make_shared<c::IsNotNull>(field);
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({field_check}),{}).empty(),"extract-only scan keeps the field rather than incorrectly strengthening to the parent");
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({eq(field,five)}),{})==
        c::ExpressionSet({field_check}),"nested field predicate infers only the extract-specific nonnull condition");
    auto l=std::make_shared<c::AttributeReference>("l",d::LogicalType::LIST(d::LogicalType::INTEGER));
    auto index=std::make_shared<c::AttributeReference>("i",d::LogicalType::INTEGER);
    auto item=std::make_shared<c::GetArrayItem>(l,index,false);
    auto item_check=std::make_shared<c::IsNotNull>(item);
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({item_check}),{})==
        c::ExpressionSet({std::make_shared<c::IsNotNull>(l),std::make_shared<c::IsNotNull>(index)}),"ordinary index is scanned through, not treated as extract-only nested field");
    auto records=std::make_shared<c::AttributeReference>("records",d::LogicalType::LIST(s->data_type()));
    auto fields=std::make_shared<c::GetArrayStructFields>(records,c::StructField{"n",d::LogicalType::INTEGER,true,{}},0,1,true);
    auto list_literal=std::make_shared<c::Literal>(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(5)}));
    check(c::ConstraintHelper::construct_is_not_null_constraints(c::ExpressionSet({eq(fields,list_literal)}),{})==
        c::ExpressionSet({std::make_shared<c::IsNotNull>(fields)}),"array struct field is retained as an extract-only proof");
    // Execute the newly inferred condition against rows selected by the source
    // conditions, including duplicate rows and rejected NULL/mismatch inputs.
    auto selected=connection.Query("SELECT a,b FROM (VALUES (5,5),(5,5),(5,NULL),(NULL,NULL),(6,6),(5,6)) t(a,b) WHERE a=b AND a=5");
    check(!selected->HasError(),"constraint soundness fixture");
    auto selected_rows=selected->Fetch();check(selected_rows && selected_rows->size()==2,"source predicate keeps duplicate qualifying rows");
    cspark::CatalystExpressionCompiler row_compiler(connection,c::AttributeSeq({a,b}));
    auto derived_native=row_compiler.compile(inferred.iterator().at(0));
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*derived_native);d::Vector out(d::LogicalType::BOOLEAN);
        executor.ExecuteExpression(*selected_rows,out);
        for(d::idx_t i=0;i<selected_rows->size();++i)check(!out.GetValue(i).IsNull() && out.GetValue(i).GetValue<bool>(),"derived condition is true for every source-selected row");});
    Fixture filtered({a},c::ExpressionSet({ab,a5,c::Literal::true_literal(),std::make_shared<Unstable>(a)}));
    check(filtered.constraints({})==c::ExpressionSet({a5,std::make_shared<c::IsNotNull>(a)}),"constraints filter constants, outside-output references and nondeterminism after inference");
    check(filtered.calls==1 && filtered.constraints({false})==filtered.constraints({true}) && filtered.calls==1,"first successful lazy options snapshot owns the cache");
    Fixture disabled({a},c::ExpressionSet({a5}));
    check(disabled.constraints({false}).empty() && disabled.constraints({true}).empty() && disabled.calls==0,"disabled lazy value skips inference and remains disabled");
    Fixture retry({a},c::ExpressionSet({a5}));retry.fail=true;
    rejects([&]{retry.constraints({});},"fixture inference failure");
    check(!retry.constraints({}).empty() && retry.calls==2,"failed lazy publication retries");
    Fixture output_retry({a},c::ExpressionSet({a5}));output_retry.fail_output=true;
    rejects([&]{output_retry.constraints({});},"fixture output failure");
    check(!output_retry.constraints({}).empty() && output_retry.calls==1,"validConstraints lazy success survives failure later in constraints computation");
    Fixture shared({a},c::ExpressionSet({a5}));std::atomic<int> good{0};std::vector<std::thread> threads;
    for(int i=0;i<12;++i)threads.emplace_back([&]{if(!shared.constraints({}).empty())++good;});
    for(auto &thread:threads)thread.join();
    check(good==12 && shared.calls==1,"concurrent reads publish one complete constraint set");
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
        auto l=std::make_shared<c::AttributeReference>("l",batch->data[0].GetType());
        auto r=std::make_shared<c::AttributeReference>("r",batch->data[1].GetType());
        cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
        d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{l->data_type(),r->data_type()});rows.SetChildCardinality(batch->size());
        for(d::idx_t i=0;i<batch->size();++i){rows.data[0].SetValue(i,batch->GetValue(0,i));rows.data[1].SetValue(i,batch->GetValue(1,i));}
        for(bool null_safe:{false,true}) {
            std::shared_ptr<const c::BinaryComparison> description=null_safe?std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualNullSafe>(l,r)):
                std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(l,r));
            auto bound=compiler.bind_equality(description);auto native=compiler.compile(bound);
            connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::BOOLEAN);executor.ExecuteExpression(rows,out);
                for(d::idx_t i=0;i<batch->size();++i)check(d::Value::NotDistinctFrom(out.GetValue(i),batch->GetValue(null_safe?3:2,i)),"native equality result agrees with SQL for scalar/nested/NaN/NULL values");});
        }
    }
    auto collated=d::LogicalType::VARCHAR_COLLATION("nocase");
    auto l=std::make_shared<c::AttributeReference>("l",collated),r=std::make_shared<c::AttributeReference>("r",collated);
    cspark::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({l,r}));
    auto eq=compiler.bind_equality(std::make_shared<c::EqualTo>(l,r));
    auto native=compiler.compile(eq);
    check(!eq->supports_constraint_substitution(),"collation equality is executable but does not prove arbitrary value substitution");
    d::DataChunk rows;rows.Initialize(d::Allocator::DefaultAllocator(),{collated,collated});rows.SetChildCardinality(1);
    rows.data[0].SetValue(0,d::Value("A"));rows.data[1].SetValue(0,d::Value("a"));
    connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*connection.context,*native);d::Vector out(d::LogicalType::BOOLEAN);executor.ExecuteExpression(rows,out);check(out.GetValue(0).GetValue<bool>(),"native PushCollation applies to equality operands");});
    auto counterexample=connection.Query("SELECT 'A' COLLATE nocase = 'a', encode('A') = encode('a'), 0.0::DOUBLE = '-0.0'::DOUBLE, signbit(0.0::DOUBLE) = signbit('-0.0'::DOUBLE)");
    check(!counterexample->HasError(),"substitution counterexample fixture");auto proof=counterexample->Fetch();
    check(proof->GetValue(0,0).GetValue<bool>() && !proof->GetValue(1,0).GetValue<bool>() && proof->GetValue(2,0).GetValue<bool>() && !proof->GetValue(3,0).GetValue<bool>(),"native collation/float equality does not imply identical results in every expression");
    check(c::ConstraintHelper::infer_additional_constraints(c::ExpressionSet({eq,std::make_shared<c::IsNull>(l)})).empty(),"unproved domains do not drive substitutions");
}
}
int main(){try{equality_and_inference();native_equality();std::cout<<"Equality and constraint composition passed\n";return 0;}
catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
