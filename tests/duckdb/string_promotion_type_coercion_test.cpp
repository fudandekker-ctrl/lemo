#include "cspark/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool b,const char *s){if(!b)throw std::runtime_error(s);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+s);}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected string promotion shape");return r;}
E lit(d::Value v){return std::make_shared<Literal>(std::move(v));}E text(const char *v){return lit(d::Value(v));}E integer(int v){return lit(d::Value::INTEGER(v));}E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e,"s")},std::make_shared<OneRowRelation>());}E value(P p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value oracle(d::Connection &c,const std::string &sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();auto rows=r->Fetch();check(rows&&rows->size()==1,"SQL oracle cardinality");return rows->GetValue(0,0);}
void setting(d::Connection &c,const char *sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const PromoteStrings>r):rule_(std::move(r)){}
protected:std::string name()const override{return "OrdinaryPromoteStringsBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(4,true,"stringPromotionTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const PromoteStrings>rule_;
};
void arithmetic_and_wrappers(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto bindings=cspark::native_string_promotion_type_coercion_bindings(c);auto helper=std::make_shared<StringPromotionTypeCoercion>(bindings);auto rule=std::make_shared<PromoteStrings>(helper,true);Batch batch(rule);
    auto l=text("1.5"),r=text("2.25");auto raw=std::make_shared<Add>(l,r);auto first=as<Add>(helper->apply(raw));check(as<Cast>(first->left())->child()==l&&first->right()==r,"one invocation changes only the left string");
    auto second=as<Add>(helper->apply(first));check(as<Cast>(second->right())->child()==r&&second->left()==first->left(),"next invocation handles the right string");
    raw->set_tag_value(TreeNodeTag<std::string>{"string-promotion"},std::string("kept"));auto p=project(raw);auto id=as<Alias>(as<Project>(p)->project_list()[0])->expr_id();auto out=batch.execute(p);auto result=as<Add>(value(out));
    check(result->get_tag_value(TreeNodeTag<std::string>{"string-promotion"})==std::optional<std::string>("kept")&&as<Alias>(as<Project>(out)->project_list()[0])->expr_id()==id&&batch.execute(out)->fast_equals(*out),"FixedPoint retains alias/tag identity and converges after two sides");
    check(raw->left()==l&&raw->right()==r,"source tree immutable");auto bound=cspark::bind_native_binary_arithmetic(c,result);check(compiler.evaluate_constant(bound)==oracle(c,"SELECT CAST('1.5' AS DOUBLE)+CAST('2.25' AS DOUBLE)"),"rule Casts feed real native arithmetic compiler");
    for(auto kind:{BinaryArithmeticKind::Add,BinaryArithmeticKind::Subtract,BinaryArithmeticKind::Multiply,BinaryArithmeticKind::Divide}){
        auto build=[&](E left,E right)->E{switch(kind){case BinaryArithmeticKind::Add:return std::make_shared<Add>(left,right);case BinaryArithmeticKind::Subtract:return std::make_shared<Subtract>(left,right);case BinaryArithmeticKind::Multiply:return std::make_shared<Multiply>(left,right);case BinaryArithmeticKind::Divide:return std::make_shared<Divide>(left,right);default:throw std::runtime_error("fixture kind");}};
        for(bool reverse:{false,true}){auto interval=lit(d::Value(d::LogicalType::INTERVAL));auto node=reverse?build(interval,text("a")):build(text("a"),interval);check(helper->apply(node)==node,"all native interval guard directions preserve arithmetic input");}
        auto node=build(integer(2),text("3"));auto converted=as<BinaryArithmetic>(helper->apply(node));check(converted->left()==node->children()[0]&&as<Cast>(converted->right())->child()==node->children()[1],"right-only source branch");}
    auto implicit=std::make_shared<ImplicitTypeCasts>(std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(c)));
    CombinedTypeCoercionRule combined({std::make_shared<PromoteStrings>(helper),implicit});auto prepared=as<Add>(value(combined.apply(project(std::make_shared<Add>(text("2.5"),integer(2))))));check(prepared->left()->data_type()==d::LogicalType::DOUBLE&&prepared->right()->data_type()==d::LogicalType::DOUBLE,"real later Implicit consumes one-sided string arithmetic preparation");
    check(compiler.evaluate_constant(cspark::bind_native_binary_arithmetic(c,prepared))==d::Value::DOUBLE(4.5),"combined output binds and executes natively");
    auto unresolved=project(std::make_shared<Add>(text("a"),std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"x"})));check(rule->apply(unresolved)==unresolved,"wrapper waits unresolved children");auto analyzed=project(raw);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed plan skipped");
    StringPromotionTypeCoercion missing;rejects([&]{missing.apply(raw);},"not configured");StringPromotionTypeCoercion invalid({{},[](E e,d::LogicalType t){return std::make_shared<Cast>(e,t);}});rejects([&]{invalid.apply(raw);},"incompatible descriptor");
    auto bad=as<BinaryArithmetic>(helper->apply(std::make_shared<Add>(text("bad"),lit(d::Value::DOUBLE(1)))));rejects([&]{compiler.evaluate_constant(cspark::bind_native_binary_arithmetic(c,bad));},"bad");
}
void comparison_mechanism(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto native=cspark::native_string_promotion_type_coercion_bindings(c);std::vector<std::string>events;
    auto factory=[&](E e,d::LogicalType t){events.push_back(e->data_type().id()==d::LogicalTypeId::VARCHAR?"left-cast":"right-cast");return native.cast(e,t);};
    auto explicit_common=[&](const std::shared_ptr<const BinaryComparison>&)->std::optional<AnnotatedType>{events.push_back("common");return AnnotatedType(d::LogicalType::DOUBLE);};StringPromotionTypeCoercion trace({explicit_common,factory});
    auto p=std::make_shared<LessThan>(text("1.5"),integer(2));auto q=as<LessThan>(trace.apply(p));check(events==std::vector<std::string>{"common","common","left-cast","right-cast"},"guard/body common queries and left/right cast order match fixed source");check(as<Cast>(q->left())->child()==p->left()&&as<Cast>(q->right())->child()==p->right(),"comparison keeps original children under casts");
    events.clear();int calls=0;StringPromotionTypeCoercion none({[&](const auto&)->std::optional<AnnotatedType>{++calls;return {};},factory});check(none.apply(p)==p&&calls==1&&events.empty(),"None guard queries once and casts nothing");
    calls=0;StringPromotionTypeCoercion changing({[&](const auto&)->std::optional<AnnotatedType>{if(++calls==1)return AnnotatedType(d::LogicalType::DOUBLE);return {};},factory});rejects([&]{changing.apply(p);},"changed or is incomplete");check(calls==2,"second common result must not be silently ignored");
    calls=0;StringPromotionTypeCoercion body_error({[&](const auto&)->std::optional<AnnotatedType>{if(++calls==1)return AnnotatedType(d::LogicalType::DOUBLE);throw std::runtime_error("second common failure");},factory});rejects([&]{body_error.apply(p);},"second common failure");check(calls==2,"body type errors propagate after successful guard");
    StringPromotionTypeCoercion throwing({[](const auto&)->std::optional<AnnotatedType>{throw std::runtime_error("native common failure");},factory});rejects([&]{throwing.apply(p);},"native common failure");
    auto timestamp=lit(oracle(c,"SELECT TIMESTAMPTZ '2024-01-01 00:00:00.123456+00'"));
    auto query_cast=[&](E e,d::LogicalType t){return compiler.bind_cast(std::make_shared<Cast>(e,t));};
    check(d::CastFunctionSet::Get(*c.context).CanOverrideDefaultCast(d::LogicalType::VARCHAR,d::LogicalType::TIMESTAMP_TZ),"fixed SDK instant cast uses a registered provider");
    rejects([&]{StringPromotionTypeCoercion(native).apply(std::make_shared<EqualTo>(text("2024-01-01"),timestamp));},"custom cast requires qualified provider");
    // Explicit same-query native provider verifies the source matcher/branch.
    // It does not establish default extension identity or cross-instance TZ qualification.
    StringPromotionTypeCoercion special({[](const auto&)->std::optional<AnnotatedType>{throw std::runtime_error("finder must be bypassed");},query_cast});
    for(bool reverse:{false,true})for(bool safe:{false,true}){E a=text("2024-01-01 00:00:00.123456+00"),b=timestamp;if(reverse)std::swap(a,b);std::shared_ptr<const BinaryComparison> input=safe?std::shared_ptr<const BinaryComparison>(std::make_shared<EqualNullSafe>(a,b)):std::make_shared<EqualTo>(a,b);auto converted=as<BinaryComparison>(special.apply(input));check(converted->left()->data_type()==d::LogicalType::TIMESTAMP_TZ&&converted->right()->data_type()==d::LogicalType::TIMESTAMP_TZ,"Equality instant matcher covers both equalities/directions and short circuits finder");check(compiler.evaluate_constant(compiler.bind_comparison(converted))==d::Value::BOOLEAN(true),"special timestamp comparison executes natively");}
    auto ntz=lit(oracle(c,"SELECT TIMESTAMP '2024-01-01'"));calls=0;StringPromotionTypeCoercion no_special({[&](const auto&)->std::optional<AnnotatedType>{++calls;return {};},native.cast});auto ntz_eq=std::make_shared<EqualTo>(text("2024-01-01"),ntz);check(no_special.apply(ntz_eq)==ntz_eq&&calls==1,"TIMESTAMP NTZ does not enter instant equality special case");
    auto helper=StringPromotionTypeCoercion(native);auto eq=as<EqualTo>(helper.apply(std::make_shared<EqualTo>(null(),text("x"))));check(dynamic_cast<const Literal*>(eq->left().get())&&!dynamic_cast<const Cast*>(eq->left().get())&&eq->left()->data_type()==d::LogicalType::VARCHAR,"untyped NULL becomes typed native Literal, not Cast");check(compiler.evaluate_constant(compiler.bind_comparison(eq)).IsNull(),"typed NULL comparison native execution");
    auto annotations=TypeAnnotations::native_empty(d::LogicalType::VARCHAR);auto annotated=std::make_shared<Literal>(d::Value("x"),annotations);StringPromotionTypeCoercion annotated_target({[&](const auto&)->std::optional<AnnotatedType>{return AnnotatedType(d::LogicalType::VARCHAR,annotations);},native.cast});auto typed=as<EqualTo>(annotated_target.apply(std::make_shared<EqualTo>(null(),annotated)));check(typed->left()->type_annotations()==annotations&&typed->right()==annotated,"qualified provider target annotations retained in typed NULL Literal");
    auto null_cast=compiler.bind_cast(std::make_shared<Cast>(null(),d::LogicalType::SQLNULL));rejects([&]{helper.apply(std::make_shared<EqualTo>(null_cast,text("x")));},"nonliteral NullType elimination is not qualified");
}
void native_targets_and_lifetime(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto bindings=cspark::native_string_promotion_type_coercion_bindings(c);StringPromotionTypeCoercion helper(bindings);
    auto numeric=std::make_shared<LessThan>(integer(1),lit(d::Value::BIGINT(2)));check(!bindings.comparison_type(numeric)&&helper.apply(numeric)==numeric,"numeric/numeric native common type is outside source PromoteStrings eligibility");
    auto nested=std::make_shared<AttributeReference>("array",d::LogicalType::LIST(d::LogicalType::INTEGER));auto complex=std::make_shared<EqualTo>(nested,text("x"));check(helper.apply(complex)==complex,"source complex/string comparison nonmatch");
    auto column_string=std::make_shared<AttributeReference>("a",d::LogicalType::VARCHAR),column_int=std::make_shared<AttributeReference>("b",d::LogicalType::INTEGER);auto ordering=std::make_shared<GreaterThan>(column_string,column_int);check(!bindings.comparison_type(ordering)&&helper.apply(ordering)==ordering,"known native ordering refusal is not equality promotion");
    auto rejected_sql=c.Query("SELECT a>b FROM (VALUES ('3',2)) t(a,b)");rejected_sql->Complete();check(rejected_sql->HasError(),"independent native SQL rejects VARCHAR-column ordering against INTEGER");
    auto integer_cmp=as<GreaterThan>(helper.apply(std::make_shared<GreaterThan>(text("123"),integer(1))));check(integer_cmp->left()->data_type()==d::LogicalType::INTEGER&&compiler.evaluate_constant(compiler.bind_comparison(integer_cmp))==oracle(c,"SELECT '123'>1"),"actual operation/literal-aware native comparison target and result");
    auto decimal=lit(oracle(c,"SELECT 0.50::DECIMAL(6,2)"));auto decimal_cmp=as<GreaterThan>(helper.apply(std::make_shared<GreaterThan>(text("1.5"),decimal)));check(decimal_cmp->left()->data_type()==d::LogicalType::DECIMAL(6,2)&&decimal_cmp->right()==decimal,"native DECIMAL comparison target is preserved instead of Spark fixed DOUBLE");check(compiler.evaluate_constant(compiler.bind_comparison(decimal_cmp))==oracle(c,"SELECT '1.5'>0.50::DECIMAL(6,2)"),"native decimal comparison matches independent SQL");
    auto same=std::make_shared<LessThan>(text("a"),text("b"));check(helper.apply(same)==same,"same-type string children retain identity");
    auto date=lit(oracle(c,"SELECT DATE '2024-01-01'")),timestamp=lit(oracle(c,"SELECT TIMESTAMPTZ '2024-01-01 00:00:01+00'"));auto date_instant=std::make_shared<LessThan>(date,timestamp);rejects([&]{helper.apply(date_instant);},"custom cast requires qualified provider");auto qualified=bindings;qualified.cast=[&](E e,d::LogicalType t){return compiler.bind_cast(std::make_shared<Cast>(e,t));};auto dt=as<LessThan>(StringPromotionTypeCoercion(qualified).apply(date_instant));check(dt->left()->data_type()==d::LogicalType::TIMESTAMP_TZ&&dt->right()==timestamp,"source date/instant exception is eligible without strings");check(compiler.evaluate_constant(compiler.bind_comparison(dt))==d::Value::BOOLEAN(true),"native date/instant result");
    auto ntz=lit(oracle(c,"SELECT TIMESTAMP '2024-01-01'"));auto date_ntz=std::make_shared<LessThan>(date,ntz);check(helper.apply(date_ntz)==date_ntz,"date/NTZ does not acquire instant-only no-string eligibility");
    auto legacy=StringPromotionTypeCoercion(cspark::native_string_promotion_type_coercion_bindings(c,true));rejects([&]{legacy.apply(std::make_shared<LessThan>(text("2024-01-01"),date));},"legacy datetime-to-string policy");check(legacy.apply(same)==same,"unrelated legacy configuration does not reject other source domains");
    auto bad=as<EqualTo>(helper.apply(std::make_shared<EqualTo>(text("bad"),integer(1))));rejects([&]{compiler.evaluate_constant(compiler.bind_comparison(bad));},"bad");
    E retained;{d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);StringPromotionTypeCoercion local(cspark::native_string_promotion_type_coercion_bindings(producer));auto promoted=local.apply(std::make_shared<Add>(text("1.5"),text("2.25")));promoted=local.apply(promoted);retained=cspark::bind_native_binary_arithmetic(producer,as<BinaryArithmetic>(promoted));}
    check(compiler.evaluate_constant(retained)==d::Value::DOUBLE(3.75),"produced native descriptor owns facts after provider/producer destroyed");
    setting(c,"SET default_collation='nocase'");rejects([&]{helper.apply(same);},"session collation requires qualified provider");
}
bool never_execute(d::Vector &,d::Vector &,d::idx_t,d::CastParameters &){throw std::runtime_error("custom cast must not execute");}
void custom_cast_guard(){d::DuckDB db(nullptr);d::Connection c(db);StringPromotionTypeCoercion helper(cspark::native_string_promotion_type_coercion_bindings(c));d::CastFunctionSet::Get(*c.context).RegisterCastFunction(d::LogicalType::VARCHAR,d::LogicalType::DOUBLE,d::BoundCastInfo(never_execute));rejects([&]{helper.apply(std::make_shared<Add>(text("1"),integer(2)));},"custom cast requires qualified provider");}

}
int main(){const char *stage="arithmetic";try{arithmetic_and_wrappers();stage="comparison mechanism";comparison_mechanism();stage="native targets";native_targets_and_lifetime();stage="custom cast guard";custom_cast_guard();std::cout<<"Ordinary StringPromotion source/native contracts passed\n";}catch(const std::exception&e){std::cerr<<stage<<": "<<e.what()<<'\n';return 1;}}
