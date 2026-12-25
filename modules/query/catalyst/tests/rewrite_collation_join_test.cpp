#include "gtest_runner.hpp"
/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/analysis/rewrite_collation_join.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/execution/planning_heap.hpp"
#include <duckdb/common/exception.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
using Expr=Expression::Ptr;
using Plan=LogicalPlan::Ptr;
namespace d=duckdb;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class Error=std::invalid_argument,class F>void rejects(F action,const char *message) {
    bool rejected=false;try{action();}catch(const Error &){rejected=true;}check(rejected,message);
}
void command(d::Connection &con,const std::string &sql) {
    auto result=con.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
}
std::vector<d::Value> sql_values(d::Connection &con,const std::string &sql) {
    auto result=con.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    std::vector<d::Value> values;
    while(auto chunk=result->Fetch())for(d::idx_t i=0;i<chunk->size();++i)values.push_back(chunk->GetValue(0,i));
    return values;
}
std::vector<d::Value> compiled(d::Connection &con,const Expr &expression,const LogicalPlan::Attributes &input,const std::string &sql) {
    lemo::CatalystExpressionCompiler compiler(con,AttributeSeq(input));
    auto bound=compiler.compile(expression);
    auto result=con.Query(sql);if(result->HasError())throw std::runtime_error(result->GetError());
    check(result->GetTypes().size()==input.size(),"native input width");
    for(size_t i=0;i<input.size();++i)check(result->GetTypes()[i].EqualsIncludingCollation(input[i]->data_type()),"SQL input layout retains collated native type");
    std::vector<d::unique_ptr<d::DataChunk>> chunks;
    while(auto chunk=result->Fetch())chunks.push_back(std::move(chunk));
    std::vector<d::Value> values;
    for(const auto &chunk:chunks)con.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*con.context,*bound);d::Vector output(bound->GetReturnType());
        executor.ExecuteExpression(*chunk,output);
        for(d::idx_t i=0;i<chunk->size();++i)values.push_back(output.GetValue(i));
    });
    return values;
}
void equal_values(const std::vector<d::Value> &a,const std::vector<d::Value> &b,const char *message) {
    check(a.size()==b.size(),message);for(size_t i=0;i<a.size();++i) {
        if(a[i].IsNull() || b[i].IsNull())check(a[i].IsNull() && b[i].IsNull(),message);
        else check(a[i]==b[i],message);
    }
}
struct Pair {
    PlanningBorrow<const AttributeReference> l,r;
    Plan left,right;
    explicit Pair(const d::LogicalType &type,bool nullable=true)
        :l(make<AttributeReference>("l",type,nullable)),r(make<AttributeReference>("r",type,nullable)),
         left(make<LocalRelation>(LogicalPlan::Attributes{l})),right(make<LocalRelation>(LogicalPlan::Attributes{r})){}
    LogicalPlan::Attributes input()const{return {l,r};}
};
auto bound_join(const Pair &p,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend,bool null_safe=false,JoinHint hint={}) {
    PlanningBorrow<const BinaryComparison> equality=null_safe ? PlanningBorrow<const BinaryComparison>(make<EqualNullSafe>(p.l,p.r)) : make<EqualTo>(p.l,p.r);
    return make<Join>(p.left,p.right,make<Inner>(),backend->bind_equality(equality),std::move(hint));
}
PlanningBorrow<const Join> rewrite(const Pair &p,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend,bool null_safe=false) {
    return cast<const Join>(make<RewriteCollationJoin>(backend)->apply(bound_join(p,backend,null_safe)));
}
void scalar_contracts(std::shared_ptr<d::Connection> con,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend) {
    auto rule=make<RewriteCollationJoin>(backend);
    check(rule->rule_name()=="org.apache.spark.sql.catalyst.analysis.RewriteCollationJoin","source canonical rule name");
    Pair p(d::LogicalType::VARCHAR_COLLATION("nocase"));
    auto raw=make<CollationKey>(p.l);
    check(raw->data_type()==d::LogicalType::BLOB && !raw->resolved() && raw->check_input_data_types().is_failure(),"permanent unary description rejects missing native definition");
    auto key=cast<const CollationKey>(backend->collation_key(p.l));
    check(key && key->resolved() && key->child()==p.l && key->definition() && key->data_type()==d::LogicalType::BLOB && key->null_intolerant(),"native key retains full input and BLOB output");
    auto equivalent=cast<const CollationKey>(backend->collation_key(p.l));
    check(equivalent && key->fast_equals(*equivalent) && key->hash_code()==equivalent->hash_code(),"equivalent native key programs have value identity");
    auto changed=cast<const CollationKey>(key->with_new_children({make<Literal>(d::Value::INTEGER(1))}));
    check(changed && !changed->resolved() && changed->check_input_data_types().is_failure() && key->child()==p.l,"input type change invalidates native binding without modifying original");
    lemo::CatalystExpressionCompiler compiler(*con,AttributeSeq(p.input()));
    rejects([&]{compiler.compile(changed);},"stale key binding cannot compile");
    auto constant=make<Literal>(d::Value("AA"));
    auto binary_key=backend->collation_key(constant);
    check(binary_key->foldable() && compiler.evaluate_constant(binary_key).type()==d::LogicalType::BLOB,"native literal key can fold to BLOB");
    auto null_key=backend->collation_key(make<Literal>(d::Value(d::LogicalType::VARCHAR)));
    check(compiler.evaluate_constant(null_key).IsNull(),"NULL input remains a NULL native key");
    const std::vector<std::string> collations{"nocase","noaccent","nfc","noaccent.nocase","noaccent.noaccent"};
    for(const auto &collation:collations) {
        Pair q(d::LogicalType::VARCHAR_COLLATION(collation));
        auto original=bound_join(q,backend);original->set_analyzed();auto result=cast<const Join>(rule->apply(original));
        check(result && result!=original && result->left()==q.left && result->right()==q.right && result->output()==original->output(),"collated Join changes only condition, preserving child/output identity");
        auto eq=cast<const EqualTo>(result->condition().value());
        check(eq && cast<const CollationKey>(eq->left()) && cast<const CollationKey>(eq->right()) && eq->resolved(),"source equality contains two bound CollationKey nodes");
        const std::string rows="SELECT l COLLATE "+collation+" l,r COLLATE "+collation+" r FROM "
            "(VALUES ('AA','aa'),('Hëllö','hello'),('é','é'),(' a','a'),('a ','a'),(NULL::VARCHAR,'a'),('a',NULL::VARCHAR),(NULL::VARCHAR,NULL::VARCHAR))v(l,r)";
        equal_values(compiled(*con,result->condition().value(),q.input(),rows),sql_values(*con,"SELECT l=r FROM ("+rows+") v"),"rewritten key comparison matches native SQL equality including NULL");
        auto safe=rewrite(q,backend,true);
        check(cast<const EqualNullSafe>(safe->condition().value()) && safe->resolved(),"source null-safe equality class retained");
        const auto matches = sql_values(*con, "SELECT l IS NOT DISTINCT FROM r FROM (" + rows + ")v");
        equal_values(compiled(*con,safe->condition().value(),q.input(),rows),matches,"rewritten null-safe equality matches native SQL");
        // Use the actual rewritten BLOB expressions, including the NULL pair.
        // The independent SQL comparison determines which pairs must co-locate.
        const auto hashes = [&](const Expr &operand) {
            const auto values = compiled(*con, operand, q.input(), rows);
            check(values.size() == matches.size(), "collation routing fixture width");
            d::Vector keys(d::LogicalType::BLOB), hash(d::LogicalType::HASH);
            for (size_t i = 0; i < values.size(); ++i) keys.SetValue(i, values[i]);
            d::VectorOperations::Hash(keys, hash, values.size());
            std::vector<uint64_t> result;
            for (size_t i = 0; i < values.size(); ++i) result.push_back(hash.GetValue(i).GetValue<uint64_t>());
            return result;
        };
        const auto left = hashes(eq->left()), right = hashes(eq->right());
        for (size_t i = 0; i < matches.size(); ++i)
            if (matches[i].GetValue<bool>()) check(left[i] == right[i], "matching Join keys must have equal routing hashes");
        check(rule->apply(result)==result,"key rewrite is idempotent");
    }
    // Compare the compiled rewritten predicate over all candidate pairs with
    // a real native SQL JOIN, rather than only observing one scalar function.
    const std::string pairs="SELECT l.s COLLATE nocase l,r.s COLLATE nocase r FROM "
        "(VALUES ('aa'),('bb'),(NULL::VARCHAR))l(s) CROSS JOIN (VALUES ('AA'),('aa'),('x'),(NULL::VARCHAR))r(s)";
    auto matched=compiled(*con,rewrite(p,backend)->condition().value(),p.input(),pairs);
    int64_t count=0;for(const auto &value:matched)if(!value.IsNull() && value.GetValue<bool>())++count;
    auto native_count=sql_values(*con,"SELECT count(*) FROM "
        "(SELECT s COLLATE nocase s FROM (VALUES ('aa'),('bb'),(NULL::VARCHAR))t(s))l JOIN "
        "(SELECT s COLLATE nocase s FROM (VALUES ('AA'),('aa'),('x'),(NULL::VARCHAR))t(s))r ON l.s=r.s");
    check(native_count.size()==1 && count==2 && count==native_count[0].GetValue<int64_t>(),"rewritten join predicate reproduces native SQL JOIN matches and NULL rejection");
    auto hinted=bound_join(p,backend,false,JoinHint{HintInfo{BROADCAST},HintInfo{SHUFFLE_HASH}});
    auto hinted_result=cast<const Join>(rule->apply(hinted));
    check(hinted_result && hinted_result->hint()==hinted->hint(),"join hint survives source copy");
    Pair binary(d::LogicalType::VARCHAR_COLLATION("binary"));auto b=bound_join(binary,backend);
    check(rule->apply(b)==b,"explicit binary equality has no key rewrite");
    Pair ints(d::LogicalType::INTEGER);auto i=bound_join(ints,backend);
    check(rule->apply(i)==i,"non-string binary-stable type remains unchanged");
    auto no_condition=make<Join>(p.left,p.right,make<Inner>());
    check(rule->apply(no_condition)==no_condition,"conditionless join remains unchanged");
    auto nonattribute=make<Join>(p.left,p.right,make<Inner>(),make<EqualTo>(make<Alias>(p.l,"display"),p.r));
    check(rule->apply(nonattribute)==nonattribute,"source rule only targets direct AttributeReference equality");
    auto ordering=make<Join>(p.left,p.right,make<Inner>(),compiler.bind_comparison(make<LessThan>(p.l,p.r)));
    check(rule->apply(ordering)==ordering,"source equality rewrite does not change ordering comparisons");
    auto held_join=bound_join(p,backend);
    auto subplan=make<Project>(Project::ProjectList{make<Alias>(held_join->condition().value(),"one")},held_join);
    auto held=make<ScalarSubquery>(subplan);
    auto host=make<Project>(Project::ProjectList{make<Alias>(held,"s")},make<OneRowRelation>());
    check(rule->apply(host)==host && held->plan()==subplan,"ordinary plan traversal does not enter held subquery plans");
    rejects([&]{rule->apply({});},"null input rejected");
}
void nested_contracts(std::shared_ptr<d::Connection> con,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend) {
    const auto text=d::LogicalType::VARCHAR_COLLATION("nocase");
    const auto structure=d::LogicalType::STRUCT({{"s",text},{"n",d::LogicalType::INTEGER}});
    Pair p(structure);auto joined=rewrite(p,backend);
    auto equality=cast<const EqualTo>(joined->condition().value());
    check(equality && cast<const If>(equality->left()) && cast<const If>(equality->right()),"source struct recursion retains whole-struct NULL guard");
    const std::string struct_rows="SELECT struct_pack(s := 'AA' COLLATE nocase,n := 1) l,struct_pack(s := 'aa' COLLATE nocase,n := 1) r UNION ALL "
        "SELECT struct_pack(s := NULL::VARCHAR COLLATE nocase,n := 2),struct_pack(s := NULL::VARCHAR COLLATE nocase,n := 2) UNION ALL "
        "SELECT NULL::STRUCT(s VARCHAR,n INTEGER),struct_pack(s := 'a' COLLATE nocase,n := 1)";
    equal_values(compiled(*con,joined->condition().value(),p.input(),struct_rows),sql_values(*con,"SELECT l=r FROM ("+struct_rows+")v"),"nested struct keys agree with native SQL including NULL fields and NULL struct");
    Pair arrays(d::LogicalType::LIST(text));auto array_join=rewrite(arrays,backend);
    auto array_eq=cast<const EqualTo>(array_join->condition().value());
    check(array_eq && cast<const ArrayTransform>(array_eq->left()) && cast<const ArrayTransform>(array_eq->right()),"source array recursion uses lexical ArrayTransform");
    const std::string array_rows="SELECT ['AA' COLLATE nocase,NULL::VARCHAR] l,['aa' COLLATE nocase,NULL::VARCHAR] r UNION ALL "
        "SELECT ['A' COLLATE nocase],['b' COLLATE nocase] UNION ALL SELECT NULL::VARCHAR[],['a' COLLATE nocase]";
    equal_values(compiled(*con,array_join->condition().value(),arrays.input(),array_rows),sql_values(*con,"SELECT l=r FROM ("+array_rows+")v"),"nested array key equality agrees with native SQL");
    auto map=d::LogicalType::MAP(d::LogicalType::INTEGER,text);Pair maps(map);
    rejects([&]{make<RewriteCollationJoin>(backend)->apply(bound_join(maps,backend));},"non-binary native MAP joins require explicit adaptation");
}
// collation_binding.cpp deliberately does not recurse into aliased containers.
// Preserve this native boundary instead of stripping the alias and changing '='.
void aliased_container_contracts(std::shared_ptr<d::Connection> con,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend) {
    const auto text=d::LogicalType::VARCHAR_COLLATION("nocase");
    const auto type=d::LogicalType::STRUCT({{"s",text}}).WithAlias("my_struct");
    Pair pair(type);
    auto equality=backend->bind_equality(make<EqualTo>(pair.l,pair.r));
    lemo::CatalystExpressionCompiler compiler(*con,AttributeSeq(pair.input()));
    auto native=compiler.compile(equality);
    d::DataChunk input;input.Initialize(*con->context,{type,type});input.SetChildCardinality(1);
    input.SetValue(0,0,d::Value::STRUCT(type,{d::Value("AA")}));
    input.SetValue(1,0,d::Value::STRUCT(type,{d::Value("aa")}));
    con->context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*con->context,*native);d::Vector result(native->GetReturnType());
        executor.ExecuteExpression(input,result);
        check(!result.GetValue(0).IsNull() && !result.GetValue(0).GetValue<bool>(),"native alias container preserves binary field comparison despite nested nocase");
    });
    auto join=make<Join>(pair.left,pair.right,make<Inner>(),equality);
    rejects([&]{make<RewriteCollationJoin>(backend)->apply(join);},"do not cross native alias callback boundary to merge distinct keys");
    for(const auto &other:d::vector<d::LogicalType>{d::LogicalType::LIST(text).WithAlias("my_list"),
        d::LogicalType::ARRAY(text,2).WithAlias("my_array"),
        d::LogicalType::STRUCT({{"nested",d::LogicalType::LIST(text).WithAlias("my_nested")}})})
        rejects([&]{backend->is_binary_stable(AnnotatedType(other));},"nested/list/array alias callback domains explicitly require adaptation");
}
void environment_contracts(std::shared_ptr<d::Connection> con,const PlanningBorrow<const lemo::NativeCollationJoinBackend> &backend) {
    d::DuckDB default_database(nullptr);
    auto owner = std::make_unique<d::Connection>(default_database);
    command(*owner, "SET SESSION default_collation='nocase'");
    auto default_lease = lemo::NativePlanningConnection::create(std::move(owner));
    auto default_connection = default_lease.get();
    auto default_backend = make<lemo::NativeCollationJoinBackend>(default_lease);
    check(!default_backend->is_binary_stable(AnnotatedType(d::LogicalType::VARCHAR)) && default_backend->is_binary_stable(AnnotatedType(d::LogicalType::VARCHAR_COLLATION("binary"))),"native default collation, not name emptiness, determines binary stability");
    Pair p(d::LogicalType::VARCHAR);auto result=rewrite(p,default_backend);
    equal_values(compiled(*default_connection,result->condition().value(),p.input(),"SELECT 'A'::VARCHAR l,'a'::VARCHAR r"),std::vector<d::Value>{d::Value::BOOLEAN(true)},"unannotated input honors current native default collation");
    for(const auto &name:std::vector<std::string>{"no_such_csp_collation","rtrim"})
        rejects<d::Exception>([&]{backend->collation_key(make<AttributeReference>("x",d::LogicalType::VARCHAR_COLLATION(name)));},"unknown native collation is not mapped or ignored");
    // Old producer engine and connection must be gone before restore.
    PlanningBorrow<const CollationKey> key;
    PlanningBorrow<const AttributeReference> a;
    {
        d::DuckDB db(nullptr);auto owner=std::make_unique<d::Connection>(db);command(*owner,"SET SESSION default_collation='nocase'");
        a=make<AttributeReference>("a",d::LogicalType::VARCHAR);
        key=lemo::bind_native_collation_key(*owner,make<CollationKey>(a));
    }
    d::DuckDB db(nullptr);d::Connection consumer(db);command(consumer,"SET SESSION default_collation='nocase'");
    equal_values(compiled(consumer,key,{a},"SELECT 'AA'::VARCHAR"),sql_values(consumer,"SELECT encode('aa')"),"key definition restores after producer destruction in matching native environment");
    command(consumer,"SET SESSION default_collation=''");
    rejects([&]{lemo::CatalystExpressionCompiler(consumer,AttributeSeq({a})).compile(key);},"changed native default collation rejects stale key definition");
    Pair ambient(d::LogicalType::VARCHAR);
    auto default_join=rewrite(ambient,default_backend);
    check(bool(cast<const CollationKey>(cast<const EqualTo>(default_join->condition().value())->left())),"empty type collation consults query default rather than assuming binary");
    equal_values(compiled(*default_connection,default_join->condition().value(),ambient.input(),"SELECT 'AA'::VARCHAR l,'aa'::VARCHAR r"),std::vector<d::Value>{d::Value::BOOLEAN(true)},"default nocase key comparison matches native equality");
    Pair explicit_binary(d::LogicalType::VARCHAR_COLLATION("binary"));
    auto binary_join=bound_join(explicit_binary,default_backend);
    check(make<RewriteCollationJoin>(default_backend)->apply(binary_join)==binary_join,"explicit binary overrides non-binary session default");
    for(const auto &name:std::vector<std::string>{"missing_lemo_collation","rtrim","UTF8_LCASE"})
        rejects<d::Exception>([&]{backend->collation_key(make<AttributeReference>("x",d::LogicalType::VARCHAR_COLLATION(name)));},"unknown or unmapped Spark collation name must not silently fall back");
    bool icu=false;
    for(const auto &v:sql_values(*con,"SELECT collname FROM pragma_collations()"))if(v.GetValue<std::string>()=="en")icu=true;
    if(icu) {
        Pair q(d::LogicalType::VARCHAR_COLLATION("en"));auto join=rewrite(q,backend);
        equal_values(compiled(*con,join->condition().value(),q.input(),"SELECT 'hello' COLLATE en l,'hello' COLLATE en r"),std::vector<d::Value>{d::Value::BOOLEAN(true)},"ICU BLOB key path compares without encode roundtrip");
        Expr restored_key;PlanningBorrow<const AttributeReference> icu_input;
        {
            d::DuckDB producer_db(nullptr);auto producer=std::make_unique<d::Connection>(producer_db);
            icu_input=make<AttributeReference>("v",d::LogicalType::VARCHAR_COLLATION("en"));
            restored_key=lemo::bind_native_collation_key(*producer,make<CollationKey>(icu_input));
        }
        const std::string icu_rows="SELECT 'é' COLLATE en v UNION ALL SELECT 'é' COLLATE en";
        auto keys=compiled(*con,restored_key,{icu_input},icu_rows);
        check(keys.size()==2 && keys[0].type()==d::LogicalType::BLOB && keys[1].type()==d::LogicalType::BLOB,"ICU key snapshot restores BLOB output after producer destruction");
        auto native_equal=sql_values(*con,"SELECT ('é' COLLATE en)=('é' COLLATE en)");
        check(native_equal.size()==1 && (keys[0]==keys[1])==native_equal[0].GetValue<bool>(),"restored ICU binary key equality matches current native comparator");
        rejects<d::Exception>([&]{backend->collation_key(make<AttributeReference>("x",d::LogicalType::VARCHAR_COLLATION("nfc.en")));},"two non-combinable native collations are rejected");
        std::cout<<"ICU en key path covered\n";
    } else std::cout<<"ICU en unavailable: BLOB collator path not runtime-covered\n";
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        d::DuckDB db(nullptr);auto lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto con=lease.get();
        auto backend=make<lemo::NativeCollationJoinBackend>(lease);
        scenario(con, backend);
    });
}
} // namespace

TEST(RewriteCollationJoin, ScalarContracts) {
    with_fixture([](const auto &con, auto &backend) { scalar_contracts(con,backend); });
}

TEST(RewriteCollationJoin, NestedContracts) {
    with_fixture([](const auto &con, auto &backend) { nested_contracts(con,backend); });
}

TEST(RewriteCollationJoin, AliasedContainerContracts) {
    with_fixture([](const auto &con, auto &backend) { aliased_container_contracts(con,backend); });
}

TEST(RewriteCollationJoin, EnvironmentContracts) {
    with_fixture([](const auto &con, auto &backend) { environment_contracts(con,backend); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
