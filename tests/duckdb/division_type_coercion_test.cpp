#include "cspark/catalyst/analysis/division_type_coercion.hpp"
#include "cspark/catalyst/analysis/implicit_type_coercion.hpp"
#include "cspark/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <atomic>
#include <iostream>
#include <thread>
namespace {
using namespace cspark::catalyst; namespace d=duckdb; using E=Expression::Ptr; using P=LogicalPlan::Ptr;
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+s);}
template<class T,class U>auto as(const std::shared_ptr<U> &p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected division shape");return r;}
E lit(d::Value v){return std::make_shared<Literal>(std::move(v));} E integer(int v){return lit(d::Value::INTEGER(v));} E real(double v){return lit(d::Value::DOUBLE(v));} E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e,"quotient")},std::make_shared<OneRowRelation>());} E value(P p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value sql_value(d::Connection &c,const std::string &sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();auto rows=r->Fetch();check(rows&&rows->size()==1,"oracle cardinality");return rows->GetValue(0,0);}
void setting(d::Connection &c,const std::string &sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const Division>r):rule_(std::move(r)){}
protected:std::string name()const override{return "DivisionSourceBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(3,true,"divisionTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const Division>rule_;
};
// Metadata-only observation/fault fixture; no SQL calculation is implemented.
class TypeProbe final:public LeafExpression{
public:TypeProbe(d::LogicalType type,std::shared_ptr<std::atomic<int>> reads,bool fail=false):type_(std::move(type)),reads_(std::move(reads)),fail_(fail){}
    d::LogicalType data_type()const override{++*reads_;if(fail_)throw std::runtime_error("right type failure");return type_;}
    bool nullable()const override{return false;}std::string node_name()const override{return "TypeProbe";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:bool same_parameters(const Expression &e)const override{const auto &v=static_cast<const TypeProbe&>(e);return type_==v.type_&&reads_==v.reads_&&fail_==v.fail_;}
    size_t parameter_hash()const override{return type_.Hash();}Ptr copy_with_children(Children)const override{return std::make_shared<TypeProbe>(type_,reads_,fail_);}
private:const d::LogicalType type_;const std::shared_ptr<std::atomic<int>> reads_;const bool fail_;
};
void analysis_type_contract(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));
    auto left=std::make_shared<AttributeReference>("left",d::LogicalType::INTEGER),right=std::make_shared<AttributeReference>("right",d::LogicalType::BIGINT);
    std::vector<std::shared_ptr<const BinaryArithmetic>> raw{std::make_shared<Add>(left,right),std::make_shared<Subtract>(left,right),std::make_shared<Multiply>(left,right),std::make_shared<Divide>(left,right)};
    for(const auto &e:raw){check(e->data_type()==d::LogicalType::INTEGER&&!e->resolved()&&!e->foldable(),"source input-side analysis type does not grant execution eligibility");
        auto alias=std::make_shared<Alias>(e,"x");check(dynamic_cast<const UnresolvedAttribute*>(alias->to_attribute().get()),"unbound arithmetic cannot publish an output attribute");
        rejects([&]{compiler.compile(e);},"requires a resolved expression");rejects([&]{compiler.evaluate_constant(e);},"requires a resolved expression");
        rejects([&]{cspark::restore_native_binary_arithmetic(c,*e);},"valid native definition provider");}
    auto nested=std::make_shared<Divide>(std::make_shared<Add>(integer(1),integer(2)),integer(3));check(nested->data_type()==d::LogicalType::INTEGER&&!nested->children_resolved(),"nested unresolved arithmetic still exposes only source analysis type");
    auto prepared=cspark::bind_native_binary_arithmetic(c,raw[0]);check(prepared->resolved()&&prepared->data_type()==d::LogicalType::BIGINT&&raw[0]->data_type()==d::LogicalType::INTEGER,"native result supersedes analysis input domain on a new immutable descriptor");
    auto stale=as<BinaryArithmetic>(prepared->with_new_children({real(1),right}));check(stale->data_type()==d::LogicalType::DOUBLE&&!stale->resolved(),"stale definition grants no execution even if analysis type is readable");rejects([&]{compiler.compile(stale);},"requires a resolved expression");
    auto reads=std::make_shared<std::atomic<int>>(0);auto cached=std::make_shared<Divide>(std::make_shared<TypeProbe>(d::LogicalType::INTEGER,reads),std::make_shared<TypeProbe>(d::LogicalType::BIGINT,reads));
    std::vector<std::thread>threads;std::atomic<int>ok{0};for(int i=0;i<8;++i)threads.emplace_back([&]{if(cached->data_type()==d::LogicalType::INTEGER)++ok;});for(auto &t:threads)t.join();check(ok==8&&*reads==2,"source lazy analysis type reads both sides once across concurrent readers");
    auto changed=as<Divide>(cached->with_new_children({real(1),integer(2)}));check(changed->data_type()==d::LogicalType::DOUBLE&&cached->data_type()==d::LogicalType::INTEGER,"copy never reuses source internalDataType cache for changed children");
    auto bad_reads=std::make_shared<std::atomic<int>>(0);auto bad=std::make_shared<Divide>(real(1),std::make_shared<TypeProbe>(d::LogicalType::INTEGER,bad_reads,true));
    rejects([&]{bad->data_type();},"right type failure");DivisionTypeCoercion helper;rejects([&]{helper.apply(bad);},"right type failure");check(*bad_reads==2,"Double early return never skips source right type access or caches a failed initialization");
    auto dec=lit(sql_value(c,"SELECT 2::DECIMAL(6,2)"));auto decimal_raw=std::make_shared<Divide>(dec,dec);rejects([&]{decimal_raw->data_type();},"decimal result type requires binding");rejects([&]{helper.apply(decimal_raw);},"decimal result type requires binding");
    auto native_decimal=cspark::bind_native_binary_arithmetic(c,std::make_shared<Add>(dec,dec));check(native_decimal->resolved()&&native_decimal->data_type().id()==d::LogicalTypeId::DECIMAL,"existing Decimal native result remains authoritative");
}
void source_rule_and_handoff(){
    d::DuckDB db(nullptr);d::Connection c(db);setting(c,"SET ieee_floating_point_ops=false");cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));std::vector<E>order;
    auto factory=[&](E e,d::LogicalType t){order.push_back(e);return compiler.bind_cast(std::make_shared<Cast>(e,t));};auto helper=std::make_shared<DivisionTypeCoercion>(factory);auto rule=std::make_shared<Division>(helper,true);Batch batch(rule);
    auto dec=lit(sql_value(c,"SELECT 4::DECIMAL(6,2)"));struct Case{E l,r;bool casts;};
    std::vector<Case>cases{{integer(4),integer(3),true},{real(4),integer(3),false},{integer(4),real(3),true},{lit(d::Value::FLOAT(4)),integer(3),true},{dec,integer(3),false},{lit(d::Value::BIGINT(1)),null(),true},{null(),lit(d::Value::BIGINT(1)),true}};
    for(const auto &suite:{"ordinary","ANSI"})for(const auto &item:cases){(void)suite;order.clear();auto raw=std::make_shared<Divide>(item.l,item.r);raw->set_tag_value(TreeNodeTag<std::string>{"divide-test"},std::string("kept"));auto p=project(raw);auto id=as<Alias>(as<Project>(p)->project_list()[0])->expr_id();auto out=batch.execute(p);auto result=as<Divide>(value(out));
        check(order.size()==(item.casts?2:0),"source casts both inputs or neither, including already-Double right");
        if(item.casts){check(order[0]==item.l&&order[1]==item.r,"source left then right Cast order");for(size_t i=0;i<2;++i){auto cast=as<Cast>(result->children()[i]);check(cast->child()==raw->children()[i]&&cast->data_type()==d::LogicalType::DOUBLE&&cast->binding_matches_input(),"both Casts retain original children and real native proof");}}
        else check(result==raw,"Double-left or Decimal-left source guard preserves identity");
        check(as<Alias>(as<Project>(out)->project_list()[0])->expr_id()==id&&result->get_tag_value(TreeNodeTag<std::string>{"divide-test"})==std::optional<std::string>("kept")&&batch.execute(out)->fast_equals(*out),"alias/tags preserved and stable FixedPoint");
        if(item.casts){auto bound=cspark::bind_native_binary_arithmetic(c,result);auto actual=compiler.evaluate_constant(bound);auto expected=sql_value(c,"SELECT CAST("+item.l->sql()+" AS DOUBLE) / CAST("+item.r->sql()+" AS DOUBLE)");check(d::Value::NotDistinctFrom(actual,expected)&&actual.type()==d::LogicalType::DOUBLE,"coercion output feeds native division and independent SQL oracle");}}
    auto implicit=std::make_shared<ImplicitTypeCasts>(std::make_shared<ImplicitTypeCoercion>(cspark::native_implicit_type_coercion_bindings(c)));
    CombinedTypeCoercionRule combined({std::make_shared<Division>(helper),implicit});auto asymmetric=as<Divide>(value(combined.apply(project(std::make_shared<Divide>(real(4),integer(3))))));
    check(!dynamic_cast<const Cast*>(asymmetric->left().get())&&dynamic_cast<const Cast*>(asymmetric->right().get()),"real Combined Division then Implicit consumes asymmetric source no-op");check(compiler.evaluate_constant(cspark::bind_native_binary_arithmetic(c,asymmetric))==sql_value(c,"SELECT 4::DOUBLE/3::DOUBLE"),"following native type rule prepares real operator");
    auto unsupported=std::make_shared<Divide>(lit(d::Value("x")),integer(1));order.clear();check(helper->apply(unsupported)==unsupported&&order.empty(),"nonnumeric source expression is unchanged");
    auto pending=project(std::make_shared<Divide>(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"a"}),integer(2)));check(rule->apply(pending)==pending,"unresolved children wait");
    auto analyzed=project(std::make_shared<Divide>(integer(1),integer(2)));analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed plan skipped");
    DivisionTypeCoercion absent;rejects([&]{absent.apply(std::make_shared<Divide>(integer(1),integer(2)));},"not configured");DivisionTypeCoercion invalid([](E e,d::LogicalType t){return std::make_shared<Cast>(e,t);});rejects([&]{invalid.apply(std::make_shared<Divide>(integer(1),integer(2)));},"incompatible descriptor");
    auto numeric_plan=project(std::make_shared<Divide>(integer(1),integer(2)));check(ResolveBinaryArithmetic().apply(numeric_plan)==numeric_plan,"original numeric Divide datetime resolver pass-through is registered");
    auto interval=lit(d::Value(d::LogicalType::INTERVAL));rejects([&]{ResolveBinaryArithmetic().apply(project(std::make_shared<Divide>(interval,integer(2))));},"interval branches unavailable");
}
void native_qualification(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto bind=[&](E l,E r,EvalMode mode=EvalMode::Ansi){return cspark::bind_native_binary_arithmetic(c,std::make_shared<Divide>(l,r,mode));};
    rejects([&]{bind(real(1),real(2));},"ieee_floating_point_ops=false");setting(c,"SET ieee_floating_point_ops=false");
    for(auto mode:{EvalMode::Legacy,EvalMode::Try}){auto raw=std::make_shared<Divide>(real(1),real(2),mode);check(!raw->fail_on_error()&&raw->nullable(),"Divide overrides parent failOnError for TRY and Legacy");rejects([&]{cspark::bind_native_binary_arithmetic(c,raw);},"legacy/TRY");}
    rejects([&]{bind(integer(1),real(2));},"qualified unannotated DOUBLE");rejects([&]{compiler.evaluate_constant(bind(real(1),real(0)));},"zero");
    E missing=lit(d::Value(d::LogicalType::DOUBLE));check(compiler.evaluate_constant(bind(missing,real(0))).IsNull()&&compiler.evaluate_constant(bind(real(1),missing)).IsNull(),"native null/zero behavior");
    auto a=std::make_shared<AttributeReference>("a",d::LogicalType::DOUBLE),b=std::make_shared<AttributeReference>("b",d::LogicalType::DOUBLE);auto ordered=bind(a,b),swapped=bind(b,a);check(!ordered->can_commute()&&!ordered->semantic_equals(*swapped),"division is ordered and never granted Add/Multiply equivalence");
    auto stale=ordered->with_new_children({integer(1),b});check(stale->data_type()==d::LogicalType::INTEGER&&!stale->resolved(),"changed types retain only analysis facts");rejects([&]{compiler.compile(stale);},"requires a resolved expression");
    std::shared_ptr<const BinaryArithmetic> retained;{d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);setting(producer,"SET ieee_floating_point_ops=false");retained=cspark::bind_native_binary_arithmetic(producer,std::make_shared<Divide>(real(7),real(2)));}
    check(compiler.evaluate_constant(retained)==d::Value::DOUBLE(3.5),"owned description restores after producer destruction");setting(c,"SET error_on_division_by_zero=false");rejects([&]{bind(real(7),real(2));},"error_on_division_by_zero=true");rejects([&]{compiler.evaluate_constant(retained);},"error_on_division_by_zero=true");
    setting(c,"SET error_on_division_by_zero=true");setting(c,"SET ieee_floating_point_ops=true");rejects([&]{compiler.evaluate_constant(retained);},"ieee_floating_point_ops=false");
}
}
int main(){try{analysis_type_contract();source_rule_and_handoff();native_qualification();std::cout<<"Division source analysis and native contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
