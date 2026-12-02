#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "lemo/catalyst/analysis/division_type_coercion.hpp"
#include "lemo/catalyst/analysis/implicit_type_coercion.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace lemo::catalyst;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool b,const char*s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+s);}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected ANSI promotion shape");return r;}
E text(const char*s){return planning_node<Literal>(d::Value(s));}E integer(int n){return planning_node<Literal>(d::Value::INTEGER(n));}E real(double n){return planning_node<Literal>(d::Value::DOUBLE(n));}E null(){return planning_node<Literal>(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return planning_node<Project>(Project::ProjectList{planning_node<Alias>(e,"p")},planning_node<OneRowRelation>());}E value(P p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();auto v=r->Fetch();check(v&&v->size()==1,"SQL oracle cardinality");return v->GetValue(0,0);}
class Batch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const TypeCoercionRule>> fields;};friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const TypeCoercionRule> rule){return {{access.member(rule)}};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "AnsiPromoteStringsBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(4,true,"ansiPromoteStringsTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const TypeCoercionRule>> fields_;
};
class Events final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{std::tuple<int,std::vector<std::string>> fields;};friend struct lemo::catalyst::NodeFactory<Events>;static GCArgs prepare(PlanningOwnerAccess &){return {{0,{}}};}
public:Events(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    int &calls()const{return fields_.get<0>();}auto &events()const{return fields_.get<1>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable PlanningFields<int,std::vector<std::string>> fields_;
};
void source_mechanisms(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=lemo::native_ansi_string_promotion_type_coercion_bindings(access,owner);auto observations=planning_node<Events>();auto &events=observations->events();
    using CastCapture=std::tuple<CastSupport::CastFactory,PlanningBorrow<const Events>>;
    auto factory=CastSupport::CastFactory::make(access,CastCapture{native.cast,observations},[](PlanningOwnerAccess &,const CastCapture &values,E e,d::LogicalType t)->PlanningBorrow<const Cast>{std::get<1>(values)->events().push_back(e->data_type().id()==d::LogicalTypeId::VARCHAR?"string-cast":"other-cast");return std::get<0>(values)(e,t);});
    // Declared source Long target tests mechanism; the default policy is tested separately against DuckDB.
    auto source_target=AnsiStringPromotionTypeCoercionBindings::BinaryType::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Events> &value,const PlanningBorrow<const BinaryOperator> &)->std::optional<AnnotatedType>{value->events().push_back("wider");return AnnotatedType(d::LogicalType::BIGINT);});
    auto traced=planning_node<AnsiStringPromotionTypeCoercion>(AnsiStringPromotionTypeCoercionBindings{{},source_target,factory});auto raw=planning_node<EqualNullSafe>(text("2"),integer(2));auto out=as<EqualNullSafe>(traced->apply(raw));
    check(events==std::vector<std::string>{"wider","wider","string-cast","other-cast"},"source guard/body queries then left/right casts");check(as<Cast>(out->left())->child()==raw->left()&&as<Cast>(out->right())->child()==raw->right(),"original operands retained under both source-target casts");check(compiler.evaluate_constant(compiler.bind_comparison(out))==d::Value::BOOLEAN(true),"declared source Long shape uses real native casts/comparison");
    auto &calls=observations->calls();auto none_finder=AnsiStringPromotionTypeCoercionBindings::BinaryType::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Events> &value,const PlanningBorrow<const BinaryOperator> &)->std::optional<AnnotatedType>{++value->calls();return {};});auto none=planning_node<AnsiStringPromotionTypeCoercion>(AnsiStringPromotionTypeCoercionBindings{{},none_finder,native.cast});check(none->apply(raw)==raw&&calls==1,"None queries once and returns original BinaryOperator");
    calls=0;auto changed_finder=AnsiStringPromotionTypeCoercionBindings::BinaryType::make(access,observations,[](PlanningOwnerAccess &,const PlanningBorrow<const Events> &value,const PlanningBorrow<const BinaryOperator> &)->std::optional<AnnotatedType>{if(++value->calls()==1)return AnnotatedType(d::LogicalType::DOUBLE);return {};});auto changed=planning_node<AnsiStringPromotionTypeCoercion>(AnsiStringPromotionTypeCoercionBindings{{},changed_finder,native.cast});rejects([&]{changed->apply(raw);},"changed or is incomplete");
    auto no_service=planning_node<AnsiStringPromotionTypeCoercion>();rejects([&]{no_service->apply(raw);},"binary-type service unavailable");rejects([&]{no_service->find_wider_type_for_string(AnnotatedType(d::LogicalType::VARCHAR),AnnotatedType(d::LogicalType::INTEGER));},"wider-type service unavailable");
    auto invalid_cast=CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,E e,d::LogicalType t)->PlanningBorrow<const Cast>{return planning_node<Cast>(e,t);});auto bad=planning_node<AnsiStringPromotionTypeCoercion>(AnsiStringPromotionTypeCoercionBindings{{},source_target,invalid_cast});rejects([&]{bad->apply(raw);},"incompatible descriptor");
    auto helper=planning_node<AnsiStringPromotionTypeCoercion>(native);auto null_input=planning_node<EqualTo>(text("x"),null());auto typed=as<EqualTo>(helper->apply(null_input));check(typed->left()==null_input->left()&&dynamic_cast<const Literal*>((&*typed->right()))&&!dynamic_cast<const Cast*>((&*typed->right()))&&typed->right()->data_type()==d::LogicalType::VARCHAR,"NullType becomes typed Literal before equal-type branch");
    auto nonliteral=compiler.bind_cast(planning_node<Cast>(null(),d::LogicalType::SQLNULL));rejects([&]{helper->apply(planning_node<EqualTo>(text("x"),nonliteral));},"nonliteral NullType elimination is not qualified");
    auto unresolved=project(planning_node<Add>(text("1"),planning_node<UnresolvedAttribute>(std::vector<std::string>{"x"})));auto rule=planning_node<AnsiPromoteStrings>(planning_node<AnsiStringPromotionTypeCoercion>(native),true);auto combined=planning_node<AnsiCombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});check(combined->apply(unresolved)==unresolved,"ANSI wrapper waits all unresolved children inside source combination");rejects([&]{rule->apply(unresolved);},"RuleId not registered");auto analyzed=project(raw);analyzed->set_analyzed();check(combined->apply(analyzed)==analyzed,"analyzed plan skipped");
}
void unary_and_dates(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=lemo::native_ansi_string_promotion_type_coercion_bindings(access,owner);auto helper=planning_node<AnsiStringPromotionTypeCoercion>(native);auto rule=planning_node<AnsiPromoteStrings>(helper,true);auto ansi=planning_node<AnsiCombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});auto batch=planning_node<Batch>(ansi);
    auto bound_abs=lemo::bind_native_unary_arithmetic(c,planning_node<Abs>(real(-1.5)));auto stale_abs=as<Abs>(bound_abs->with_new_children({text("-2.5")}));auto fresh_abs=as<Abs>(helper->apply(stale_abs));check(!fresh_abs->function()&&fresh_abs->fail_on_error(),"source Abs creates fresh native-unbound node and preserves failOnError");check(compiler.evaluate_constant(lemo::bind_native_unary_arithmetic(c,fresh_abs))==d::Value::DOUBLE(2.5),"native Abs after source cast");
    auto legacy=as<Abs>(helper->apply(planning_node<Abs>(text("-2"),false)));check(!legacy->fail_on_error(),"Abs legacy identity preserved without claiming legacy execution");
    auto bound_minus=lemo::bind_native_unary_arithmetic(c,planning_node<UnaryMinus>(real(1)));auto stale_minus=as<UnaryMinus>(bound_minus->with_new_children({text("2.5")}));auto minus=as<UnaryMinus>(helper->apply(stale_minus));check(minus->function()==bound_minus->function(),"UnaryMinus uses source withNewChildren, retaining native fields subject to proof");check(compiler.evaluate_constant(minus)==d::Value::DOUBLE(-2.5),"native proof-valid UnaryMinus computes converted child");
    auto positive=as<UnaryPositive>(helper->apply(planning_node<UnaryPositive>(text("2.5"))));check(compiler.evaluate_constant(positive)==d::Value::DOUBLE(2.5),"new UnaryPositive uses native Cast replacement");
    for(bool sub:{false,true}){
        E left=text("2024-02-28"),right=text("2");E raw=sub?E(planning_node<DateSub>(left,right)):E(planning_node<DateAdd>(left,right));raw->set_tag_value(TreeNodeTag<std::string>{"ansi-date"},std::string("kept"));
        auto first=helper->apply(raw);check(first->children()[0]->data_type()==d::LogicalType::DATE&&first->children()[1]==right,"DateAdd/Sub left branch wins once when both are strings");auto second=helper->apply(first);check(second->children()[0]==first->children()[0]&&second->children()[1]->data_type()==d::LogicalType::INTEGER,"next pass casts only string days");
        auto p=project(raw);auto id=as<Alias>(as<Project>(p)->project_list()[0])->expr_id();auto resolved=batch->execute(p);check(value(resolved)->resolved()&&value(resolved)->get_tag_value(TreeNodeTag<std::string>{"ansi-date"})==std::optional<std::string>("kept")&&as<Alias>(as<Project>(resolved)->project_list()[0])->expr_id()==id,"Date fixedpoint, alias and tags");check(compiler.evaluate_constant(value(resolved))==oracle(c,sub?"SELECT DATE '2024-02-28'-2::INTEGER":"SELECT DATE '2024-02-28'+2::INTEGER"),"Date source casts feed actual native date arithmetic");
    }
    auto source_same=project(planning_node<DateAdd>(text("2024-02-28"),text("2")));
    auto ordinary=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<PromoteStrings>(planning_node<StringPromotionTypeCoercion>(lemo::native_string_promotion_type_coercion_bindings(access,owner)))});
    check(ordinary->apply(source_same)==source_same,"ordinary combination marks its no-op on shared source plan");check(value(batch->execute(source_same))->resolved(),"ANSI combination still visits same plan after default rule-pruning facts");
    check(RuleIdCollection().get_rule_id(ordinary->rule_name()).value()!=RuleIdCollection().get_rule_id(ansi->rule_name()).value(),"source ANSI/default combination identities remain distinct");
    auto bad=helper->apply(planning_node<DateAdd>(text("bad"),integer(1)));rejects([&]{compiler.evaluate_constant(bad);},"bad");
    auto missing=planning_node<Literal>(d::Value(d::LogicalType::VARCHAR));auto null_days=helper->apply(planning_node<DateAdd>(planning_node<Literal>(oracle(c,"SELECT DATE '2024-01-01'")),missing));check(compiler.evaluate_constant(null_days).IsNull(),"ANSI string NULL day remains native NULL, not language unboxing");
}
void native_policies(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=lemo::native_ansi_string_promotion_type_coercion_bindings(access,owner);auto helper=planning_node<AnsiStringPromotionTypeCoercion>(native);
    auto null_wider=helper->find_wider_type_for_string(AnnotatedType(d::LogicalType::VARCHAR),AnnotatedType(d::LogicalType::SQLNULL));check(null_wider&&null_wider->native_type==d::LogicalType::VARCHAR,"public type-only wider API has native policy");check(!helper->find_wider_type_for_string(AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::DOUBLE)),"no-string wider request does not claim ANSI string eligibility");
    auto ambiguous=planning_node<Add>(text("2"),integer(1));rejects([&]{oracle(c,"SELECT '2'+1");},"Could not choose a best candidate");rejects([&]{helper->apply(ambiguous);},"Could not choose a best candidate");
    auto raw=planning_node<Multiply>(text("2"),integer(1));auto common=helper->find_wider_type_for_string(raw);check(common&&common->native_type==d::LogicalType::INTEGER,"native multiplication selects INTEGER inputs rather than Spark Long");auto out=as<Multiply>(helper->apply(raw));check(out->children()[0]->data_type()==d::LogicalType::INTEGER&&out->children()[1]==raw->children()[1],"native INTEGER source-target difference is explicit");check(compiler.evaluate_constant(lemo::bind_native_binary_arithmetic(c,out))==oracle(c,"SELECT '2'*1"),"native arithmetic result matches independent SQL");
    auto a=planning_node<AttributeReference>("a",d::LogicalType::VARCHAR),b=planning_node<AttributeReference>("b",d::LogicalType::INTEGER);auto unsupported=planning_node<Add>(a,b);check(helper->apply(unsupported)==unsupported,"native overload refusal for VARCHAR column is a known no-target result");
    auto comparison=as<EqualTo>(helper->apply(planning_node<EqualTo>(a,b)));check(comparison->left()->data_type()==d::LogicalType::INTEGER&&comparison->right()==b,"comparison uses actual comparison context, unlike arithmetic no-overload");
    auto interval=planning_node<Literal>(d::Value(d::LogicalType::INTERVAL));auto no_interval=planning_node<Add>(text("1"),interval);check(helper->apply(no_interval)==no_interval,"interval/string no wider type");
    auto alias=planning_node<Alias>(text("2"),"literal_alias");auto alias_op=as<Multiply>(helper->apply(planning_node<Multiply>(alias,integer(1))));check(alias_op->left()->data_type()==d::LogicalType::INTEGER,"Alias forwarding retains native literal binding context");
    auto cast_string=compiler.bind_cast(planning_node<Cast>(text("2"),d::LogicalType::VARCHAR));auto cast_op=planning_node<Add>(cast_string,integer(1));check(helper->apply(cast_op)==cast_op,"constant Cast remains nonliteral VARCHAR for native overload eligibility");
    auto div=as<Divide>(helper->apply(planning_node<Divide>(real(3),text("2"))));check(div->left()->data_type()==d::LogicalType::DOUBLE&&div->right()->data_type()==d::LogicalType::DOUBLE,"divide metadata query prepares DOUBLE arguments under default IEEE");check(compiler.evaluate_constant(lemo::bind_native_binary_arithmetic(c,div))==d::Value::DOUBLE(1.5),"prepared division binds the native default IEEE kernel");
    auto combined=planning_node<AnsiCombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<AnsiPromoteStrings>(helper),planning_node<Division>(planning_node<DivisionTypeCoercion>(native.cast)),planning_node<ImplicitTypeCasts>(planning_node<ImplicitTypeCoercion>(lemo::native_implicit_type_coercion_bindings(access,owner)))});check(as<Multiply>(value(combined->apply(project(raw))))->left()->data_type()==d::LogicalType::INTEGER,"real Combined consumes canonical ANSI id before later type rules");

}
void producer_lifetime(){
    lemo::execution::PlanningHeapHost host;lemo::execution::PlanningRoot<const BinaryArithmetic> retained;std::weak_ptr<d::Connection> producer;
    {d::DuckDB producer_db(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(producer_db));producer=owner.get();auto local=planning_node<AnsiStringPromotionTypeCoercion>(lemo::native_ansi_string_promotion_type_coercion_bindings(access,owner));auto typed=as<BinaryArithmetic>(local->apply(planning_node<Multiply>(text("2"),integer(3))));retained=access.export_root(lemo::bind_native_binary_arithmetic(*owner.get(),typed));});host.collect();check(producer.expired(),"ANSI native description releases producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB db(nullptr);d::Connection c(db);lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));check(compiler.evaluate_constant(access.borrow(retained))==d::Value::INTEGER(6),"query services do not remain in native descriptor after producer destruction");});
    retained.reset();host.collect();host.close();
}

}
int main(){const char*stage="mechanisms";try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([&]{source_mechanisms();stage="unary/date";unary_and_dates();stage="native policy";native_policies();});producer_lifetime();std::cout<<"ANSI StringPromotion source/native contracts passed\n";}catch(const std::exception&e){std::cerr<<stage<<": "<<e.what()<<'\n';return 1;}}
