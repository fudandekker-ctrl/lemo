#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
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
using namespace cspark::catalyst;namespace d=duckdb;
using cspark::test::planning_node;using cspark::test::planning_cast;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char*m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&text){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected concat coercion shape");return r;}
E lit(d::Value v){return planning_node<Literal>(std::move(v));}E integer(int n){return lit(d::Value::INTEGER(n));}E text(std::string s){return lit(d::Value(std::move(s)));}E null(){return lit(d::Value(d::LogicalType::SQLNULL));}E blob(std::string s){return lit(d::Value::BLOB_RAW(std::move(s)));}
P project(E e){return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e),"s")},planning_node<OneRowRelation>());}E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);if(r->HasError())throw std::runtime_error(r->GetError());auto b=r->Fetch();check(b&&b->size()==1,"SQL oracle cardinality");return b->GetValue(0,0);}
bool same(const d::Value&a,const d::Value&b){return a.type()==b.type()&&a.IsNull()==b.IsNull()&&(a.IsNull()||a==b);}
class Batch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const ConcatCoercion>> fields;};friend struct cspark::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const ConcatCoercion> rule){return {{access.member(rule)}};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "ConcatCoercionSourceBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"concatCoercionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const ConcatCoercion>> fields_;
};
class Observations final:public cspark::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int,std::vector<int>> fields;};friend struct cspark::catalyst::NodeFactory<Observations>;static GCArgs prepare(PlanningOwnerAccess &){return {{0,{}}};}
public:Observations(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    int &calls()const{return fields_.get<0>();}auto &visits()const{return fields_.get<1>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable PlanningFields<int,std::vector<int>> fields_;
};
// Metadata fault only; this fixture implements no SQL value computation.
class FailingType final : public LeafExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct cspark::catalyst::NodeFactory<FailingType>;static GCArgs prepare(PlanningOwnerAccess &access){return {capture_origin(),prepare_children(access,{})};}
public:
    FailingType(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)){}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { throw std::runtime_error("type lookup failed"); }
    std::string node_name() const override { return "FailingTypeFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children) const override { return planning_node<FailingType>(); }
};
void configuration_read_order() {
    auto input = planning_node<Concat>(Expression::Children{integer(1),planning_node<FailingType>()});
    auto observations=planning_node<Observations>();auto &calls=observations->calls();auto access=CurrentAccess::get();
    auto none=ConcatTypeCoercion::ImplicitCast::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Observations> &value,const E &,const NativeInputType &)->std::optional<E>{++value->calls();return {};});
    check(planning_node<ConcatTypeCoercion>(none,true)->apply(input) == input && calls == 2,"true config short-circuits binary type scan before per-child service");
    calls = 0;
    rejects([&] { planning_node<ConcatTypeCoercion>(none,false)->apply(input); },"type lookup failed");
    check(calls == 0,"false config eagerly maps all data types before any implicit cast");
}
void source_branches_and_native_values(){
    d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*owner.get();auto access=CurrentAccess::get();cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto implicit=cspark::native_concat_type_coercion_cast(access,owner);auto helper=planning_node<ConcatTypeCoercion>(implicit);auto rule=planning_node<ConcatCoercion>(helper,true);auto batch=planning_node<Batch>(rule);
    bool generic_denies=false;connection.context->RunFunctionInTransaction([&]{generic_denies=d::CastFunctionSet::ImplicitCastCost(*connection.context,d::LogicalType::INTEGER,d::LogicalType::VARCHAR)<0;});check(generic_denies,"native generic implicit cost cannot stand in for CONCAT type binding");
    std::vector<std::pair<Expression::Children,std::string>>cases{
        {{integer(1),text("234")},"SELECT concat(1,'234')"},
        {{text("1"),blob("234")},"SELECT concat('1','234'::BLOB)"},
        {{lit(d::Value::BIGINT(1)),lit(d::Value::TINYINT(2)),lit(d::Value::DOUBLE(0.1))},"SELECT concat(1::BIGINT,2::TINYINT,0.1::DOUBLE)"},
        {{lit(d::Value::BOOLEAN(true)),lit(d::Value::FLOAT(0.1)),lit(d::Value::SMALLINT(3))},"SELECT concat(TRUE,0.1::FLOAT,3::SMALLINT)"},
        {{lit(d::Value::DECIMAL(123,7,2))},"SELECT concat(1.23::DECIMAL(7,2))"},
        {{lit(d::Value::DATE(2020,1,2)),lit(d::Value::TIMESTAMP(d::timestamp_t(0)))},"SELECT concat(DATE '2020-01-02',TIMESTAMP '1970-01-01 00:00:00')"}
    };
    for(const auto &entry:cases){auto original=planning_node<Concat>(entry.first);auto input=project(original);const TreeNodeTag<int>tag{"concat_coercion"};input->set_tag_value(tag,7);auto output=batch->execute(input);auto rewritten=as<Concat>(value(output));check(!rewritten->resolved(),"type rule does not invent native parent proof");
        for(size_t i=0;i<entry.first.size();++i){if(entry.first[i]->data_type()==d::LogicalType::VARCHAR)check(rewritten->children()[i]==entry.first[i],"existing string child retained");else check(as<Cast>(rewritten->children()[i])->child()==entry.first[i]&&rewritten->children()[i]->data_type()==d::LogicalType::VARCHAR,"source scalar inputs receive real native string Cast");}
        auto prepared=cspark::bind_native_concat(connection,rewritten->children().to_vector(),NativeConcatKind::Function);check(same(compiler.evaluate_constant(prepared),oracle(connection,entry.second)),"native text conversion and complete CONCAT match independent SQL");
        check(value(input)==original&&as<Alias>(as<Project>(input)->project_list()[0])->expr_id()==as<Alias>(as<Project>(output)->project_list()[0])->expr_id()&&output->get_tag_value(tag)==7,"original tree, output identity and tags retained");check(batch->execute(output)->fast_equals(*output),"source FixedPoint(3) converges");
    }
    auto empty=planning_node<Concat>(Expression::Children{});check(planning_node<ConcatTypeCoercion>()->apply(empty)==empty,"empty branch before capability lookup");
    auto binaries=planning_node<Concat>(Expression::Children{blob("123"),blob("456")});check(planning_node<ConcatTypeCoercion>()->apply(binaries)==binaries,"false default preserves all-binary before service lookup");
    auto binary=cspark::bind_native_concat(connection,binaries->children().to_vector(),NativeConcatKind::Operator);check(same(compiler.evaluate_constant(binary),oracle(connection,"SELECT '123'::BLOB || '456'::BLOB")),"binary false path retains native binary operation");
    auto strings=as<Concat>(planning_node<ConcatTypeCoercion>(implicit,true)->apply(binaries));for(const auto &c:strings->children())check(as<Cast>(c)->data_type()==d::LogicalType::VARCHAR,"binary-as-string true casts each child");check(same(compiler.evaluate_constant(cspark::bind_native_concat(connection,strings->children().to_vector(),NativeConcatKind::Operator)),oracle(connection,"SELECT CAST('123'::BLOB AS VARCHAR)||CAST('456'::BLOB AS VARCHAR)")),"binary true path computes native formatting");
    auto waiting=project(planning_node<Concat>(Expression::Children{planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"}),integer(1)}));check(rule->apply(waiting)->fast_equals(*waiting),"Concat children wait before data type lookup");
    auto analyzed=project(planning_node<Concat>(Expression::Children{integer(1),text("x")}));analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed subtree skipped");
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<ConcatCoercion>(helper)});auto seed=project(planning_node<Concat>(Expression::Children{integer(2),text("x")}));check(value(combined->apply(seed))->fast_equals(*value(rule->apply(seed))),"production Combined uses source transform");
}
void kind_null_arrays_and_error_contracts(){
    d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*owner.get();auto access=CurrentAccess::get();cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto implicit=cspark::native_concat_type_coercion_cast(access,owner);auto helper=planning_node<ConcatTypeCoercion>(implicit);
    for(auto kind:{NativeConcatKind::Operator,NativeConcatKind::Function}){
        auto bound=cspark::bind_native_concat(connection,{text("a"),text("b")},kind);auto changed=as<Concat>(bound->with_new_children({null(),text("x")}));auto rewritten=as<Concat>(helper->apply(changed));check(rewritten->function()==changed->function()&&rewritten->function()->kind()==kind,"kind identity survives source rewrite");auto prepared=cspark::bind_native_concat(connection,rewritten->children().to_vector(),rewritten->function()->kind());const auto sql=kind==NativeConcatKind::Operator?"SELECT CAST(NULL AS VARCHAR)||'x'":"SELECT concat(CAST(NULL AS VARCHAR),'x')";check(same(compiler.evaluate_constant(prepared),oracle(connection,sql)),"typed NULL keeps Operator/Function distinction");
        auto all=as<Concat>(helper->apply(planning_node<Concat>(Expression::Children{null(),null()})));auto all_prepared=cspark::bind_native_concat(connection,all->children().to_vector(),kind);const auto all_sql=kind==NativeConcatKind::Operator?"SELECT CAST(NULL AS VARCHAR)||CAST(NULL AS VARCHAR)":"SELECT concat(CAST(NULL AS VARCHAR),CAST(NULL AS VARCHAR))";check(same(compiler.evaluate_constant(all_prepared),oracle(connection,all_sql)),"source STRING boundary for all NULL has explicit native type oracle");
        auto blobs=cspark::bind_native_concat(connection,{blob("a"),blob("b")},NativeConcatKind::Operator);auto recast=as<Concat>(planning_node<ConcatTypeCoercion>(implicit,true)->apply(blobs));check(!recast->binding_matches_input()&&!recast->resolved()&&recast->function()->kind()==NativeConcatKind::Operator,"changing binary signature invalidates old proof while retaining kind");
    }
    auto list=lit(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));auto arrays=cspark::bind_native_concat(connection,{list,list},NativeConcatKind::Operator);check(helper->apply(arrays)==arrays,"None for LIST retains original array domain and valid native proof");
    auto observations=planning_node<Observations>();auto &visited=observations->visits();auto raw=planning_node<Concat>(Expression::Children{integer(1),integer(2),integer(3)});using Capture=std::tuple<ConcatTypeCoercion::ImplicitCast,PlanningBorrow<const Observations>>;auto partial_cast=ConcatTypeCoercion::ImplicitCast::make(access,Capture{implicit,observations},[](PlanningOwnerAccess &,const Capture &values,const E &e,const NativeInputType &t)->std::optional<E>{auto &visited=std::get<1>(values)->visits();visited.push_back(static_cast<int>(visited.size()));if(visited.size()==2)return {};return std::get<0>(values)(e,t);});auto partial=planning_node<ConcatTypeCoercion>(partial_cast);auto result=as<Concat>(partial->apply(raw));check(visited.size()==3&&as<Cast>(result->children()[0])&&result->children()[1]==raw->children()[1]&&as<Cast>(result->children()[2])&&!result->resolved(),"per-child None does not suppress remaining conversions or accept invalid heterogeneous parent");
    auto &calls=observations->calls();auto fail_cast=ConcatTypeCoercion::ImplicitCast::make(access,Capture{implicit,observations},[](PlanningOwnerAccess &,const Capture &values,const E &e,const NativeInputType &t)->std::optional<E>{if(++std::get<1>(values)->calls()==2)throw std::runtime_error("second cast failed");return std::get<0>(values)(e,t);});auto failure=planning_node<ConcatTypeCoercion>(fail_cast);rejects([&]{failure->apply(raw);},"second cast failed");check(calls==2&&raw->children()[0]->data_type()==d::LogicalType::INTEGER,"exception propagates in order without mutating original");
    rejects([&]{planning_node<ConcatTypeCoercion>()->apply(raw);},"service unavailable");
    auto wrong_cast=ConcatTypeCoercion::ImplicitCast::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<cspark::NativePlanningConnection> &value,const E &e,const NativeInputType &)->std::optional<E>{cspark::CatalystExpressionCompiler compiler(*value.get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(e,d::LogicalType::VARCHAR,CastMode::Try));});auto wrong=planning_node<ConcatTypeCoercion>(wrong_cast);rejects([&]{wrong->apply(raw);},"incompatible descriptor");
    auto missing_cast=ConcatTypeCoercion::ImplicitCast::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const E &,const NativeInputType &)->std::optional<E>{return E{};});auto missing=planning_node<ConcatTypeCoercion>(missing_cast);rejects([&]{missing->apply(raw);},"null expression");
    auto bad=compiler.bind_cast(planning_node<Cast>(text("bad"),d::LogicalType::INTEGER));auto converted=as<Concat>(helper->apply(planning_node<Concat>(Expression::Children{bad,text("x")})));auto prepared=cspark::bind_native_concat(connection,converted->children().to_vector(),NativeConcatKind::Function);rejects([&]{compiler.evaluate_constant(prepared);},"bad");
    auto collation=planning_node<AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));rejects([&]{helper->apply(planning_node<Concat>(Expression::Children{collation,text("x")}));},"collation requires qualified");

    Expression::Rule retained;{auto h=planning_node<ConcatTypeCoercion>(implicit);retained=planning_node<ConcatCoercion>(h,true)->transform();}check(retained(raw).has_value(),"transform retains helper lifetime");
}
bool never_execute(d::Vector&,d::Vector&,d::idx_t,d::CastParameters&){throw std::runtime_error("custom cast must not execute");}
void custom_cast_guard(){d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();auto implicit=cspark::native_concat_type_coercion_cast(access,owner);d::CastFunctionSet::Get(*c.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::VARCHAR,d::BoundCastInfo(never_execute));rejects([&]{planning_node<ConcatTypeCoercion>(implicit)->apply(planning_node<Concat>(Expression::Children{integer(1),text("x")}));},"custom cast requires qualified");}
void producer_lifetime(){
    cspark::execution::PlanningHeapHost host;cspark::execution::PlanningRoot<const Concat> descriptor;std::weak_ptr<d::Connection> producer;
    {d::DuckDB old(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();descriptor=access.export_root(as<Concat>(planning_node<ConcatTypeCoercion>(cspark::native_concat_type_coercion_cast(access,owner))->apply(planning_node<Concat>(Expression::Children{integer(12),text("x")}))));});host.collect();check(producer.expired(),"Concat Cast descriptions release producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto restored=access.borrow(descriptor);check(same(compiler.evaluate_constant(cspark::bind_native_concat(connection,restored->children().to_vector(),NativeConcatKind::Function)),oracle(connection,"SELECT concat(12,'x')")),"Cast descriptions rebind after producer instance destruction");});descriptor.reset();host.collect();host.close();
}

} // namespace
int main(){try{cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{configuration_read_order();source_branches_and_native_values();kind_null_arrays_and_error_contracts();custom_cast_guard();});producer_lifetime();std::cout<<"Concat coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
