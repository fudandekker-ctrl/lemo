#include "cspark/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/division_type_coercion.hpp"
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/datetime_expressions.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool b,const char*s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+s);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected ANSI promotion shape");return r;}
E text(const char*s){return std::make_shared<Literal>(d::Value(s));}E integer(int n){return std::make_shared<Literal>(d::Value::INTEGER(n));}E real(double n){return std::make_shared<Literal>(d::Value::DOUBLE(n));}E null(){return std::make_shared<Literal>(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e,"p")},std::make_shared<OneRowRelation>());}E value(P p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection&c,const std::string&sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();auto v=r->Fetch();check(v&&v->size()==1,"SQL oracle cardinality");return v->GetValue(0,0);}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const TypeCoercionRule>r):rule_(std::move(r)){}
protected:std::string name()const override{return "AnsiPromoteStringsBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(4,true,"ansiPromoteStringsTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const TypeCoercionRule>rule_;
};
void source_mechanisms(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=cspark::native_ansi_string_promotion_type_coercion_bindings(c);std::vector<std::string>events;
    auto factory=[&](E e,d::LogicalType t){events.push_back(e->data_type().id()==d::LogicalTypeId::VARCHAR?"string-cast":"other-cast");return native.cast(e,t);};
    // Declared source Long target tests mechanism; the default policy is tested separately against DuckDB.
    auto source_target=[&](const std::shared_ptr<const BinaryOperator>&)->std::optional<AnnotatedType>{events.push_back("wider");return AnnotatedType(d::LogicalType::BIGINT);};
    AnsiStringPromotionTypeCoercion traced({{},source_target,factory});auto raw=std::make_shared<EqualNullSafe>(text("2"),integer(2));auto out=as<EqualNullSafe>(traced.apply(raw));
    check(events==std::vector<std::string>{"wider","wider","string-cast","other-cast"},"source guard/body queries then left/right casts");check(as<Cast>(out->left())->child()==raw->left()&&as<Cast>(out->right())->child()==raw->right(),"original operands retained under both source-target casts");check(compiler.evaluate_constant(compiler.bind_comparison(out))==d::Value::BOOLEAN(true),"declared source Long shape uses real native casts/comparison");
    int calls=0;AnsiStringPromotionTypeCoercion none({{},[&](const auto&)->std::optional<AnnotatedType>{++calls;return {};},native.cast});check(none.apply(raw)==raw&&calls==1,"None queries once and returns original BinaryOperator");
    calls=0;AnsiStringPromotionTypeCoercion changed({{},[&](const auto&)->std::optional<AnnotatedType>{if(++calls==1)return AnnotatedType(d::LogicalType::DOUBLE);return {};},native.cast});rejects([&]{changed.apply(raw);},"changed or is incomplete");
    AnsiStringPromotionTypeCoercion no_service;rejects([&]{no_service.apply(raw);},"binary-type service unavailable");rejects([&]{no_service.find_wider_type_for_string(AnnotatedType(d::LogicalType::VARCHAR),AnnotatedType(d::LogicalType::INTEGER));},"wider-type service unavailable");
    AnsiStringPromotionTypeCoercion bad({{},source_target,[](E e,d::LogicalType t){return std::make_shared<Cast>(e,t);}});rejects([&]{bad.apply(raw);},"incompatible descriptor");
    AnsiStringPromotionTypeCoercion helper(native);auto null_input=std::make_shared<EqualTo>(text("x"),null());auto typed=as<EqualTo>(helper.apply(null_input));check(typed->left()==null_input->left()&&dynamic_cast<const Literal*>(typed->right().get())&&!dynamic_cast<const Cast*>(typed->right().get())&&typed->right()->data_type()==d::LogicalType::VARCHAR,"NullType becomes typed Literal before equal-type branch");
    auto nonliteral=compiler.bind_cast(std::make_shared<Cast>(null(),d::LogicalType::SQLNULL));rejects([&]{helper.apply(std::make_shared<EqualTo>(text("x"),nonliteral));},"nonliteral NullType elimination is not qualified");
    auto unresolved=project(std::make_shared<Add>(text("1"),std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"})));auto rule=std::make_shared<AnsiPromoteStrings>(std::make_shared<AnsiStringPromotionTypeCoercion>(native),true);auto combined=std::make_shared<AnsiCombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});check(combined->apply(unresolved)==unresolved,"ANSI wrapper waits all unresolved children inside source combination");rejects([&]{rule->apply(unresolved);},"RuleId not registered");auto analyzed=project(raw);analyzed->set_analyzed();check(combined->apply(analyzed)==analyzed,"analyzed plan skipped");
}
void unary_and_dates(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=cspark::native_ansi_string_promotion_type_coercion_bindings(c);auto helper=std::make_shared<AnsiStringPromotionTypeCoercion>(native);auto rule=std::make_shared<AnsiPromoteStrings>(helper,true);auto ansi=std::make_shared<AnsiCombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{rule});Batch batch(ansi);
    auto bound_abs=cspark::bind_native_unary_arithmetic(c,std::make_shared<Abs>(real(-1.5)));auto stale_abs=as<Abs>(bound_abs->with_new_children({text("-2.5")}));auto fresh_abs=as<Abs>(helper->apply(stale_abs));check(!fresh_abs->function()&&fresh_abs->fail_on_error(),"source Abs creates fresh native-unbound node and preserves failOnError");check(compiler.evaluate_constant(cspark::bind_native_unary_arithmetic(c,fresh_abs))==d::Value::DOUBLE(2.5),"native Abs after source cast");
    auto legacy=as<Abs>(helper->apply(std::make_shared<Abs>(text("-2"),false)));check(!legacy->fail_on_error(),"Abs legacy identity preserved without claiming legacy execution");
    auto bound_minus=cspark::bind_native_unary_arithmetic(c,std::make_shared<UnaryMinus>(real(1)));auto stale_minus=as<UnaryMinus>(bound_minus->with_new_children({text("2.5")}));auto minus=as<UnaryMinus>(helper->apply(stale_minus));check(minus->function()==bound_minus->function(),"UnaryMinus uses source withNewChildren, retaining native fields subject to proof");check(compiler.evaluate_constant(minus)==d::Value::DOUBLE(-2.5),"native proof-valid UnaryMinus computes converted child");
    auto positive=as<UnaryPositive>(helper->apply(std::make_shared<UnaryPositive>(text("2.5"))));check(compiler.evaluate_constant(positive)==d::Value::DOUBLE(2.5),"new UnaryPositive uses native Cast replacement");
    for(bool sub:{false,true}){
        E left=text("2024-02-28"),right=text("2");E raw=sub?E(std::make_shared<DateSub>(left,right)):E(std::make_shared<DateAdd>(left,right));raw->set_tag_value(TreeNodeTag<std::string>{"ansi-date"},std::string("kept"));
        auto first=helper->apply(raw);check(first->children()[0]->data_type()==d::LogicalType::DATE&&first->children()[1]==right,"DateAdd/Sub left branch wins once when both are strings");auto second=helper->apply(first);check(second->children()[0]==first->children()[0]&&second->children()[1]->data_type()==d::LogicalType::INTEGER,"next pass casts only string days");
        auto p=project(raw);auto id=as<Alias>(as<Project>(p)->project_list()[0])->expr_id();auto resolved=batch.execute(p);check(value(resolved)->resolved()&&value(resolved)->get_tag_value(TreeNodeTag<std::string>{"ansi-date"})==std::optional<std::string>("kept")&&as<Alias>(as<Project>(resolved)->project_list()[0])->expr_id()==id,"Date fixedpoint, alias and tags");check(compiler.evaluate_constant(value(resolved))==oracle(c,sub?"SELECT DATE '2024-02-28'-2::INTEGER":"SELECT DATE '2024-02-28'+2::INTEGER"),"Date source casts feed actual native date arithmetic");
    }
    auto source_same=project(std::make_shared<DateAdd>(text("2024-02-28"),text("2")));
    CombinedTypeCoercionRule ordinary({std::make_shared<PromoteStrings>(std::make_shared<StringPromotionTypeCoercion>(cspark::native_string_promotion_type_coercion_bindings(c)))});
    check(ordinary.apply(source_same)==source_same,"ordinary combination marks its no-op on shared source plan");check(value(batch.execute(source_same))->resolved(),"ANSI combination still visits same plan after default rule-pruning facts");
    check(RuleIdCollection().get_rule_id(ordinary.rule_name()).value()!=RuleIdCollection().get_rule_id(ansi->rule_name()).value(),"source ANSI/default combination identities remain distinct");
    auto bad=helper->apply(std::make_shared<DateAdd>(text("bad"),integer(1)));rejects([&]{compiler.evaluate_constant(bad);},"bad");
    auto missing=std::make_shared<Literal>(d::Value(d::LogicalType::VARCHAR));auto null_days=helper->apply(std::make_shared<DateAdd>(std::make_shared<Literal>(oracle(c,"SELECT DATE '2024-01-01'")),missing));check(compiler.evaluate_constant(null_days).IsNull(),"ANSI string NULL day remains native NULL, not language unboxing");
}
void native_policies(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=cspark::native_ansi_string_promotion_type_coercion_bindings(c);auto helper=std::make_shared<AnsiStringPromotionTypeCoercion>(native);
    auto null_wider=helper->find_wider_type_for_string(AnnotatedType(d::LogicalType::VARCHAR),AnnotatedType(d::LogicalType::SQLNULL));check(null_wider&&null_wider->native_type==d::LogicalType::VARCHAR,"public type-only wider API has native policy");check(!helper->find_wider_type_for_string(AnnotatedType(d::LogicalType::INTEGER),AnnotatedType(d::LogicalType::DOUBLE)),"no-string wider request does not claim ANSI string eligibility");
    auto ambiguous=std::make_shared<Add>(text("2"),integer(1));rejects([&]{oracle(c,"SELECT '2'+1");},"Could not choose a best candidate");rejects([&]{helper->apply(ambiguous);},"Could not choose a best candidate");
    auto raw=std::make_shared<Multiply>(text("2"),integer(1));auto common=helper->find_wider_type_for_string(raw);check(common&&common->native_type==d::LogicalType::INTEGER,"native multiplication selects INTEGER inputs rather than Spark Long");auto out=as<Multiply>(helper->apply(raw));check(out->children()[0]->data_type()==d::LogicalType::INTEGER&&out->children()[1]==raw->children()[1],"native INTEGER source-target difference is explicit");check(compiler.evaluate_constant(cspark::bind_native_binary_arithmetic(c,out))==oracle(c,"SELECT '2'*1"),"native arithmetic result matches independent SQL");
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::VARCHAR),b=std::make_shared<AttributeReference>("b",d::LogicalType::INTEGER);auto unsupported=std::make_shared<Add>(a,b);check(helper->apply(unsupported)==unsupported,"native overload refusal for VARCHAR column is a known no-target result");
    auto comparison=as<EqualTo>(helper->apply(std::make_shared<EqualTo>(a,b)));check(comparison->left()->data_type()==d::LogicalType::INTEGER&&comparison->right()==b,"comparison uses actual comparison context, unlike arithmetic no-overload");
    auto interval=std::make_shared<Literal>(d::Value(d::LogicalType::INTERVAL));auto no_interval=std::make_shared<Add>(text("1"),interval);check(helper->apply(no_interval)==no_interval,"interval/string no wider type");
    auto alias=std::make_shared<Alias>(text("2"),"literal_alias");auto alias_op=as<Multiply>(helper->apply(std::make_shared<Multiply>(alias,integer(1))));check(alias_op->left()->data_type()==d::LogicalType::INTEGER,"Alias forwarding retains native literal binding context");
    auto cast_string=compiler.bind_cast(std::make_shared<Cast>(text("2"),d::LogicalType::VARCHAR));auto cast_op=std::make_shared<Add>(cast_string,integer(1));check(helper->apply(cast_op)==cast_op,"constant Cast remains nonliteral VARCHAR for native overload eligibility");
    auto div=as<Divide>(helper->apply(std::make_shared<Divide>(real(3),text("2"))));check(div->left()->data_type()==d::LogicalType::DOUBLE&&div->right()->data_type()==d::LogicalType::DOUBLE,"divide metadata query may select signature under default IEEE without granting execution");rejects([&]{cspark::bind_native_binary_arithmetic(c,div);},"ieee_floating_point_ops=false");
    AnsiCombinedTypeCoercionRule combined({std::make_shared<AnsiPromoteStrings>(helper),std::make_shared<Division>(std::make_shared<DivisionTypeCoercion>(native.cast)),std::make_shared<ImplicitTypeCasts>(std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(c)))});check(as<Multiply>(value(combined.apply(project(raw))))->left()->data_type()==d::LogicalType::INTEGER,"real Combined consumes canonical ANSI id before later type rules");
    E retained;{d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);AnsiStringPromotionTypeCoercion local(cspark::native_ansi_string_promotion_type_coercion_bindings(producer));auto typed=as<BinaryArithmetic>(local.apply(std::make_shared<Multiply>(text("2"),integer(3))));retained=cspark::bind_native_binary_arithmetic(producer,typed);}check(compiler.evaluate_constant(retained)==d::Value::INTEGER(6),"query services do not remain in native descriptor after producer destruction");
}
}
int main(){const char*stage="mechanisms";try{source_mechanisms();stage="unary/date";unary_and_dates();stage="native policy";native_policies();std::cout<<"ANSI StringPromotion source/native contracts passed\n";}catch(const std::exception&e){std::cerr<<stage<<": "<<e.what()<<'\n';return 1;}}
