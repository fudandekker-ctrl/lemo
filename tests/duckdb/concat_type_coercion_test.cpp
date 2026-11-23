#include "cspark/catalyst/analysis/concat_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_concat.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char*m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&text){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected concat coercion shape");return r;}
E lit(d::Value v){return std::make_shared<Literal>(std::move(v));}E integer(int n){return lit(d::Value::INTEGER(n));}E text(std::string s){return lit(d::Value(std::move(s)));}E null(){return lit(d::Value(d::LogicalType::SQLNULL));}E blob(std::string s){return lit(d::Value::BLOB_RAW(std::move(s)));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e),"s")},std::make_shared<OneRowRelation>());}E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);if(r->HasError())throw std::runtime_error(r->GetError());auto b=r->Fetch();check(b&&b->size()==1,"SQL oracle cardinality");return b->GetValue(0,0);}
bool same(const d::Value&a,const d::Value&b){return a.type()==b.type()&&a.IsNull()==b.IsNull()&&(a.IsNull()||a==b);}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const ConcatCoercion>rule):rule_(std::move(rule)){}
protected:std::string name()const override{return "ConcatCoercionSourceBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(3,true,"concatCoercionTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const ConcatCoercion>rule_;
};
// Metadata fault only; this fixture implements no SQL value computation.
class FailingType final : public LeafExpression {
public:
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { throw std::runtime_error("type lookup failed"); }
    std::string node_name() const override { return "FailingTypeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return std::make_shared<FailingType>(); }
};
void configuration_read_order() {
    auto input = std::make_shared<Concat>(Expression::Children{integer(1),std::make_shared<FailingType>()});
    int calls = 0;
    auto none = [&](const E &, const NativeInputType &) -> std::optional<E> { ++calls; return {}; };
    check(ConcatTypeCoercion(none,true).apply(input) == input && calls == 2,"true config short-circuits binary type scan before per-child service");
    calls = 0;
    rejects([&] { ConcatTypeCoercion(none,false).apply(input); },"type lookup failed");
    check(calls == 0,"false config eagerly maps all data types before any implicit cast");
}
void source_branches_and_native_values(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto implicit=cspark::native_concat_type_coercion_cast(connection);auto helper=std::make_shared<ConcatTypeCoercion>(implicit);auto rule=std::make_shared<ConcatCoercion>(helper,true);Batch batch(rule);
    bool generic_denies=false;connection.context->RunFunctionInTransaction([&]{generic_denies=d::CastFunctionSet::ImplicitCastCost(*connection.context,d::LogicalType::INTEGER,d::LogicalType::VARCHAR)<0;});check(generic_denies,"native generic implicit cost cannot stand in for CONCAT type binding");
    std::vector<std::pair<Expression::Children,std::string>>cases{
        {{integer(1),text("234")},"SELECT concat(1,'234')"},
        {{text("1"),blob("234")},"SELECT concat('1','234'::BLOB)"},
        {{lit(d::Value::BIGINT(1)),lit(d::Value::TINYINT(2)),lit(d::Value::DOUBLE(0.1))},"SELECT concat(1::BIGINT,2::TINYINT,0.1::DOUBLE)"},
        {{lit(d::Value::BOOLEAN(true)),lit(d::Value::FLOAT(0.1)),lit(d::Value::SMALLINT(3))},"SELECT concat(TRUE,0.1::FLOAT,3::SMALLINT)"},
        {{lit(d::Value::DECIMAL(123,7,2))},"SELECT concat(1.23::DECIMAL(7,2))"},
        {{lit(d::Value::DATE(2020,1,2)),lit(d::Value::TIMESTAMP(d::timestamp_t(0)))},"SELECT concat(DATE '2020-01-02',TIMESTAMP '1970-01-01 00:00:00')"}
    };
    for(const auto &entry:cases){auto original=std::make_shared<Concat>(entry.first);auto input=project(original);const TreeNodeTag<int>tag{"concat_coercion"};input->set_tag_value(tag,7);auto output=batch.execute(input);auto rewritten=as<Concat>(value(output));check(!rewritten->resolved(),"type rule does not invent native parent proof");
        for(size_t i=0;i<entry.first.size();++i){if(entry.first[i]->data_type()==d::LogicalType::VARCHAR)check(rewritten->children()[i]==entry.first[i],"existing string child retained");else check(as<Cast>(rewritten->children()[i])->child()==entry.first[i]&&rewritten->children()[i]->data_type()==d::LogicalType::VARCHAR,"source scalar inputs receive real native string Cast");}
        auto prepared=cspark::bind_native_concat(connection,rewritten->children(),NativeConcatKind::Function);check(same(compiler.evaluate_constant(prepared),oracle(connection,entry.second)),"native text conversion and complete CONCAT match independent SQL");
        check(value(input)==original&&as<Alias>(as<Project>(input)->project_list()[0])->expr_id()==as<Alias>(as<Project>(output)->project_list()[0])->expr_id()&&output->get_tag_value(tag)==7,"original tree, output identity and tags retained");check(batch.execute(output)->fast_equals(*output),"source FixedPoint(3) converges");
    }
    auto empty=std::make_shared<Concat>(Expression::Children{});check(ConcatTypeCoercion().apply(empty)==empty,"empty branch before capability lookup");
    auto binaries=std::make_shared<Concat>(Expression::Children{blob("123"),blob("456")});check(ConcatTypeCoercion().apply(binaries)==binaries,"false default preserves all-binary before service lookup");
    auto binary=cspark::bind_native_concat(connection,binaries->children(),NativeConcatKind::Operator);check(same(compiler.evaluate_constant(binary),oracle(connection,"SELECT '123'::BLOB || '456'::BLOB")),"binary false path retains native binary operation");
    auto strings=as<Concat>(ConcatTypeCoercion(implicit,true).apply(binaries));for(const auto &c:strings->children())check(as<Cast>(c)->data_type()==d::LogicalType::VARCHAR,"binary-as-string true casts each child");check(same(compiler.evaluate_constant(cspark::bind_native_concat(connection,strings->children(),NativeConcatKind::Operator)),oracle(connection,"SELECT CAST('123'::BLOB AS VARCHAR)||CAST('456'::BLOB AS VARCHAR)")),"binary true path computes native formatting");
    auto waiting=project(std::make_shared<Concat>(Expression::Children{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"}),integer(1)}));check(rule->apply(waiting)->fast_equals(*waiting),"Concat children wait before data type lookup");
    auto analyzed=project(std::make_shared<Concat>(Expression::Children{integer(1),text("x")}));analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed subtree skipped");
    CombinedTypeCoercionRule combined({std::make_shared<ConcatCoercion>(helper)});auto seed=project(std::make_shared<Concat>(Expression::Children{integer(2),text("x")}));check(value(combined.apply(seed))->fast_equals(*value(rule->apply(seed))),"production Combined uses source transform");
}
void kind_null_arrays_and_error_contracts(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto implicit=cspark::native_concat_type_coercion_cast(connection);ConcatTypeCoercion helper(implicit);
    for(auto kind:{NativeConcatKind::Operator,NativeConcatKind::Function}){
        auto bound=cspark::bind_native_concat(connection,{text("a"),text("b")},kind);auto changed=as<Concat>(bound->with_new_children({null(),text("x")}));auto rewritten=as<Concat>(helper.apply(changed));check(rewritten->function()==changed->function()&&rewritten->function()->kind()==kind,"kind identity survives source rewrite");auto prepared=cspark::bind_native_concat(connection,rewritten->children(),rewritten->function()->kind());const auto sql=kind==NativeConcatKind::Operator?"SELECT CAST(NULL AS VARCHAR)||'x'":"SELECT concat(CAST(NULL AS VARCHAR),'x')";check(same(compiler.evaluate_constant(prepared),oracle(connection,sql)),"typed NULL keeps Operator/Function distinction");
        auto all=as<Concat>(helper.apply(std::make_shared<Concat>(Expression::Children{null(),null()})));auto all_prepared=cspark::bind_native_concat(connection,all->children(),kind);const auto all_sql=kind==NativeConcatKind::Operator?"SELECT CAST(NULL AS VARCHAR)||CAST(NULL AS VARCHAR)":"SELECT concat(CAST(NULL AS VARCHAR),CAST(NULL AS VARCHAR))";check(same(compiler.evaluate_constant(all_prepared),oracle(connection,all_sql)),"source STRING boundary for all NULL has explicit native type oracle");
        auto blobs=cspark::bind_native_concat(connection,{blob("a"),blob("b")},NativeConcatKind::Operator);auto recast=as<Concat>(ConcatTypeCoercion(implicit,true).apply(blobs));check(!recast->binding_matches_input()&&!recast->resolved()&&recast->function()->kind()==NativeConcatKind::Operator,"changing binary signature invalidates old proof while retaining kind");
    }
    auto list=lit(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));auto arrays=cspark::bind_native_concat(connection,{list,list},NativeConcatKind::Operator);check(helper.apply(arrays)==arrays,"None for LIST retains original array domain and valid native proof");
    std::vector<int>visited;auto raw=std::make_shared<Concat>(Expression::Children{integer(1),integer(2),integer(3)});ConcatTypeCoercion partial([&](const E&e,const NativeInputType&t)->std::optional<E>{visited.push_back(static_cast<int>(visited.size()));if(visited.size()==2)return {};return implicit(e,t);});auto result=as<Concat>(partial.apply(raw));check(visited.size()==3&&as<Cast>(result->children()[0])&&result->children()[1]==raw->children()[1]&&as<Cast>(result->children()[2])&&!result->resolved(),"per-child None does not suppress remaining conversions or accept invalid heterogeneous parent");
    int calls=0;ConcatTypeCoercion failure([&](const E&e,const NativeInputType&t)->std::optional<E>{if(++calls==2)throw std::runtime_error("second cast failed");return implicit(e,t);});rejects([&]{failure.apply(raw);},"second cast failed");check(calls==2&&raw->children()[0]->data_type()==d::LogicalType::INTEGER,"exception propagates in order without mutating original");
    rejects([&]{ConcatTypeCoercion().apply(raw);},"service unavailable");
    ConcatTypeCoercion wrong([&](const E&e,const NativeInputType&)->std::optional<E>{return compiler.bind_cast(std::make_shared<Cast>(e,d::LogicalType::VARCHAR,CastMode::Try));});rejects([&]{wrong.apply(raw);},"incompatible descriptor");
    ConcatTypeCoercion missing([](const E&,const NativeInputType&)->std::optional<E>{return E{};});rejects([&]{missing.apply(raw);},"null expression");
    auto bad=compiler.bind_cast(std::make_shared<Cast>(text("bad"),d::LogicalType::INTEGER));auto converted=as<Concat>(helper.apply(std::make_shared<Concat>(Expression::Children{bad,text("x")})));auto prepared=cspark::bind_native_concat(connection,converted->children(),NativeConcatKind::Function);rejects([&]{compiler.evaluate_constant(prepared);},"bad");
    auto collation=std::make_shared<AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));rejects([&]{helper.apply(std::make_shared<Concat>(Expression::Children{collation,text("x")}));},"collation requires qualified");
    E descriptor;{d::DuckDB old(nullptr);d::Connection c(old);descriptor=ConcatTypeCoercion(cspark::native_concat_type_coercion_cast(c)).apply(std::make_shared<Concat>(Expression::Children{integer(12),text("x")}));}auto restored=as<Concat>(descriptor);check(same(compiler.evaluate_constant(cspark::bind_native_concat(connection,restored->children(),NativeConcatKind::Function)),oracle(connection,"SELECT concat(12,'x')")),"Cast descriptions rebind after producer instance destruction");
    Expression::Rule retained;{auto h=std::make_shared<ConcatTypeCoercion>(implicit);retained=ConcatCoercion(h,true).transform();}check(retained(raw).has_value(),"transform retains helper lifetime");
}
bool never_execute(d::Vector&,d::Vector&,d::idx_t,d::CastParameters&){throw std::runtime_error("custom cast must not execute");}
void custom_cast_guard(){d::DuckDB db(nullptr);d::Connection c(db);auto implicit=cspark::native_concat_type_coercion_cast(c);d::CastFunctionSet::Get(*c.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::VARCHAR,d::BoundCastInfo(never_execute));rejects([&]{ConcatTypeCoercion(implicit).apply(std::make_shared<Concat>(Expression::Children{integer(1),text("x")}));},"custom cast requires qualified");}
} // namespace
int main(){try{configuration_read_order();source_branches_and_native_values();kind_null_arrays_and_error_contracts();custom_cast_guard();std::cout<<"Concat coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
