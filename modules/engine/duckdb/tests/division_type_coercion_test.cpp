#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/division_type_coercion.hpp"
#include "lemo/catalyst/analysis/implicit_type_coercion.hpp"
#include "lemo/catalyst/analysis/resolve_binary_arithmetic.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include <duckdb.hpp>
#include <atomic>
#include <iostream>
#include <thread>
namespace {
using namespace lemo::catalyst; namespace d=duckdb; using E=Expression::Ptr; using P=LogicalPlan::Ptr;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool ok,const char *m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection: "+s);}
template<class T,class U>auto as(const PlanningBorrow<U> &p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected division shape");return r;}
E lit(d::Value v){return planning_node<Literal>(std::move(v));} E integer(int v){return lit(d::Value::INTEGER(v));} E real(double v){return lit(d::Value::DOUBLE(v));} E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return planning_node<Project>(Project::ProjectList{planning_node<Alias>(e,"quotient")},planning_node<OneRowRelation>());} E value(P p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
d::Value sql_value(d::Connection &c,const std::string &sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();auto rows=r->Fetch();check(rows&&rows->size()==1,"oracle cardinality");return rows->GetValue(0,0);}
void setting(d::Connection &c,const std::string &sql){auto r=c.Query(sql);r->Complete();if(r->HasError())r->ThrowError();}
class Batch final : public RuleExecutor<LogicalPlan> {
    struct GCArgs{std::tuple<cppgc::Member<const Division>> fields;};friend struct lemo::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const Division> rule){return {{access.member(rule)}};}
public:
    Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name() const override { return "DivisionSourceBatch"; }
    std::vector<RuleExecutor<LogicalPlan>::Batch> batches() const override {auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"divisionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const Division>> fields_;
};
class CastOrder final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<CastOrder>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    CastOrder(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}
    void record(const E &value)const{fields_.get<0>().push_back(CurrentAccess::get().member(value));}
    auto values()const{return member_view(fields_.get<0>());}void clear()const{fields_.get<0>().clear();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_{std::tuple<std::vector<cppgc::Member<const Expression>>>{}};
};
class Counts final:public lemo::execution::PlanningHeapObject {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Counts>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Counts(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable std::atomic<int> value{0};
};
// Metadata-only observation/fault fixture; no SQL calculation is implemented.
class TypeProbe final:public LeafExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<QualifiedNative<d::LogicalType>,cppgc::Member<const Counts>,bool> fields;};friend struct lemo::catalyst::NodeFactory<TypeProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,d::LogicalType type,PlanningBorrow<const Counts> reads,bool fail=false){return {capture_origin(),prepare_children(access,{}),{qualify_native(std::move(type)),access.member(reads),fail}};}
    auto reads()const{auto access=CurrentAccess::get();return access.local(fields_.get<1>());}
public:
    TypeProbe(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    d::LogicalType data_type()const override{++reads()->value;if(fields_.get<2>())throw std::runtime_error("right type failure");return fields_.get<0>().get();}
    bool nullable()const override{return false;}std::string node_name()const override{return "TypeProbe";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
    bool same_parameters(const Expression &e)const override{const auto &v=static_cast<const TypeProbe&>(e);return fields_.get<0>().get()==v.fields_.get<0>().get()&&reads()==v.reads()&&fields_.get<2>()==v.fields_.get<2>();}
    size_t parameter_hash()const override{return fields_.get<0>().get().Hash();}
    Ptr copy_with_children(Children)const override{return planning_node<TypeProbe>(fields_.get<0>().get(),reads(),fields_.get<2>());}
private:PlanningFields<QualifiedNative<d::LogicalType>,cppgc::Member<const Counts>,bool> fields_;
};
void analysis_type_contract(){
    d::DuckDB db(nullptr);d::Connection c(db);lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));
    auto left=planning_node<AttributeReference>("left",d::LogicalType::INTEGER),right=planning_node<AttributeReference>("right",d::LogicalType::BIGINT);
    std::vector<PlanningBorrow<const BinaryArithmetic>> raw{planning_node<Add>(left,right),planning_node<Subtract>(left,right),planning_node<Multiply>(left,right),planning_node<Divide>(left,right)};
    for(const auto &e:raw){check(e->data_type()==d::LogicalType::INTEGER&&!e->resolved()&&!e->foldable(),"source input-side analysis type does not grant execution eligibility");
        auto alias=planning_node<Alias>(e,"x");check(dynamic_cast<const UnresolvedAttribute*>((&*alias->to_attribute())),"unbound arithmetic cannot publish an output attribute");
        rejects([&]{compiler.compile(e);},"requires a resolved expression");rejects([&]{compiler.evaluate_constant(e);},"requires a resolved expression");
        rejects([&]{lemo::restore_native_binary_arithmetic(c,*e);},"valid native definition provider");}
    auto nested=planning_node<Divide>(planning_node<Add>(integer(1),integer(2)),integer(3));check(nested->data_type()==d::LogicalType::INTEGER&&!nested->children_resolved(),"nested unresolved arithmetic still exposes only source analysis type");
    auto prepared=lemo::bind_native_binary_arithmetic(c,raw[0]);check(prepared->resolved()&&prepared->data_type()==d::LogicalType::BIGINT&&raw[0]->data_type()==d::LogicalType::INTEGER,"native result supersedes analysis input domain on a new immutable descriptor");
    auto stale=as<BinaryArithmetic>(prepared->with_new_children({real(1),right}));check(stale->data_type()==d::LogicalType::DOUBLE&&!stale->resolved(),"stale definition grants no execution even if analysis type is readable");rejects([&]{compiler.compile(stale);},"requires a resolved expression");
    auto bad_reads=planning_node<Counts>();auto bad=planning_node<Divide>(real(1),planning_node<TypeProbe>(d::LogicalType::INTEGER,bad_reads,true));
    rejects([&]{bad->data_type();},"right type failure");auto helper=planning_node<DivisionTypeCoercion>();rejects([&]{helper->apply(bad);},"right type failure");check(bad_reads->value==2,"Double early return never skips source right type access or caches a failed initialization");
    auto dec=lit(sql_value(c,"SELECT 2::DECIMAL(6,2)"));auto decimal_raw=planning_node<Divide>(dec,dec);rejects([&]{decimal_raw->data_type();},"decimal result type requires binding");rejects([&]{helper->apply(decimal_raw);},"decimal result type requires binding");
    auto native_decimal=lemo::bind_native_binary_arithmetic(c,planning_node<Add>(dec,dec));check(native_decimal->resolved()&&native_decimal->data_type().id()==d::LogicalTypeId::DECIMAL,"existing Decimal native result remains authoritative");
}
void analysis_type_concurrent(){
    lemo::execution::PlanningHeapHost host;
    lemo::execution::PlanningRoot<const Counts> reads_root;lemo::execution::PlanningRoot<const Divide> cached_root;
    host.invoke([&](PlanningOwnerAccess &access){auto reads=planning_node<Counts>();reads_root=access.export_root(reads);cached_root=access.export_root(planning_node<Divide>(planning_node<TypeProbe>(d::LogicalType::INTEGER,reads),planning_node<TypeProbe>(d::LogicalType::BIGINT,reads)));});
    std::vector<std::thread> threads;std::atomic<int> ok{0};
    for(int i=0;i<8;++i)threads.emplace_back([&]{if(host.invoke([&](PlanningOwnerAccess &access){return access.borrow(cached_root)->data_type()==d::LogicalType::INTEGER;}))++ok;});
    for(auto &t:threads)t.join();
    host.invoke([&](PlanningOwnerAccess &access){auto reads=access.borrow(reads_root);auto cached=access.borrow(cached_root);
        check(ok==8&&reads->value==2,"source lazy analysis type reads both sides once across concurrent readers");
        auto changed=as<Divide>(cached->with_new_children({real(1),integer(2)}));check(changed->data_type()==d::LogicalType::DOUBLE&&cached->data_type()==d::LogicalType::INTEGER,"copy never reuses source internalDataType cache for changed children");
    });
    cached_root.reset();reads_root.reset();host.collect();host.close();
}
void source_rule_and_handoff(){
    d::DuckDB db(nullptr);
    auto connection = std::make_unique<d::Connection>(db);
    setting(*connection, "SET ieee_floating_point_ops=false");
    auto owner = lemo::NativePlanningConnection::create(std::move(connection));
    auto &c = *owner.get();lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto order=planning_node<CastOrder>();
    auto access=CurrentAccess::get();using Capture=std::tuple<QualifiedNative<lemo::NativePlanningConnection>,PlanningBorrow<const CastOrder>>;
    auto factory=CastSupport::CastFactory::make(access,Capture{qualify_native(owner),order},[](PlanningOwnerAccess &,const Capture &values,E e,d::LogicalType t)->PlanningBorrow<const Cast>{std::get<1>(values)->record(e);lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),AttributeSeq({}));return compiler.bind_cast(planning_node<Cast>(e,t));});auto helper=planning_node<DivisionTypeCoercion>(factory);auto rule=planning_node<Division>(helper,true);auto batch=planning_node<Batch>(rule);
    auto dec=lit(sql_value(c,"SELECT 4::DECIMAL(6,2)"));struct Case{E l,r;bool casts;};
    std::vector<Case>cases{{integer(4),integer(3),true},{real(4),integer(3),false},{integer(4),real(3),true},{lit(d::Value::FLOAT(4)),integer(3),true},{dec,integer(3),false},{lit(d::Value::BIGINT(1)),null(),true},{null(),lit(d::Value::BIGINT(1)),true}};
    for(const auto &suite:{"ordinary","ANSI"})for(const auto &item:cases){(void)suite;order->clear();auto raw=planning_node<Divide>(item.l,item.r);raw->set_tag_value(TreeNodeTag<std::string>{"divide-test"},std::string("kept"));auto p=project(raw);auto id=as<Alias>(as<Project>(p)->project_list()[0])->expr_id();auto out=batch->execute(p);auto result=as<Divide>(value(out));
        check(order->values().size()==(item.casts?2:0),"source casts both inputs or neither, including already-Double right");
        if(item.casts){check(order->values()[0]==item.l&&order->values()[1]==item.r,"source left then right Cast order");for(size_t i=0;i<2;++i){auto cast=as<Cast>(result->children()[i]);check(cast->child()==raw->children()[i]&&cast->data_type()==d::LogicalType::DOUBLE&&cast->binding_matches_input(),"both Casts retain original children and real native proof");}}
        else check(result==raw,"Double-left or Decimal-left source guard preserves identity");
        check(as<Alias>(as<Project>(out)->project_list()[0])->expr_id()==id&&result->get_tag_value(TreeNodeTag<std::string>{"divide-test"})==std::optional<std::string>("kept")&&batch->execute(out)->fast_equals(*out),"alias/tags preserved and stable FixedPoint");
        if(item.casts){auto bound=lemo::bind_native_binary_arithmetic(c,result);auto actual=compiler.evaluate_constant(bound);auto expected=sql_value(c,"SELECT CAST("+item.l->sql()+" AS DOUBLE) / CAST("+item.r->sql()+" AS DOUBLE)");check(d::Value::NotDistinctFrom(actual,expected)&&actual.type()==d::LogicalType::DOUBLE,"coercion output feeds native division and independent SQL oracle");}}
    auto implicit=planning_node<ImplicitTypeCasts>(planning_node<ImplicitTypeCoercion>(lemo::native_implicit_type_coercion_bindings(access,owner)));
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<Division>(helper),implicit});auto asymmetric=as<Divide>(value(combined->apply(project(planning_node<Divide>(real(4),integer(3))))));
    check(!dynamic_cast<const Cast*>((&*asymmetric->left()))&&dynamic_cast<const Cast*>((&*asymmetric->right())),"real Combined Division then Implicit consumes asymmetric source no-op");check(compiler.evaluate_constant(lemo::bind_native_binary_arithmetic(c,asymmetric))==sql_value(c,"SELECT 4::DOUBLE/3::DOUBLE"),"following native type rule prepares real operator");
    auto unsupported=planning_node<Divide>(lit(d::Value("x")),integer(1));order->clear();check(helper->apply(unsupported)==unsupported&&order->values().empty(),"nonnumeric source expression is unchanged");
    auto pending=project(planning_node<Divide>(planning_node<UnresolvedAttribute>(std::vector<std::string>{"a"}),integer(2)));check(rule->apply(pending)==pending,"unresolved children wait");
    auto analyzed=project(planning_node<Divide>(integer(1),integer(2)));analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed plan skipped");
    auto absent=planning_node<DivisionTypeCoercion>();rejects([&]{absent->apply(planning_node<Divide>(integer(1),integer(2)));},"not configured");auto invalid=planning_node<DivisionTypeCoercion>(CastSupport::CastFactory::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,E e,d::LogicalType t)->PlanningBorrow<const Cast>{return planning_node<Cast>(e,t);}));rejects([&]{invalid->apply(planning_node<Divide>(integer(1),integer(2)));},"incompatible descriptor");
    auto numeric_plan=project(planning_node<Divide>(integer(1),integer(2)));check(planning_node<ResolveBinaryArithmetic>()->apply(numeric_plan)==numeric_plan,"original numeric Divide datetime resolver pass-through is registered");
    auto interval=lit(d::Value(d::LogicalType::INTERVAL));rejects([&]{planning_node<ResolveBinaryArithmetic>()->apply(project(planning_node<Divide>(interval,integer(2))));},"interval branches unavailable");
}
void native_qualification(){
    d::DuckDB db(nullptr);d::Connection c(db);lemo::CatalystExpressionCompiler compiler(c,AttributeSeq({}));
    auto bind=[&](E l,E r,EvalMode mode=EvalMode::Ansi){return lemo::bind_native_binary_arithmetic(c,planning_node<Divide>(l,r,mode));};
    for (const auto &pair : std::vector<std::pair<double,double>>{{7,2},{7,0},{-7,0},{0,0}}) {
        const auto actual=compiler.evaluate_constant(bind(real(pair.first),real(pair.second)));
        const auto expected=sql_value(c,"SELECT "+std::to_string(pair.first)+"::DOUBLE / "+std::to_string(pair.second)+"::DOUBLE");
        check(d::Value::NotDistinctFrom(actual,expected),"default Divide agrees with native finite/Inf/NaN SQL results");
    }
    const auto ieee_bound=bind(real(7),real(2));
    setting(c,"SET error_on_division_by_zero=false");
    rejects([&]{compiler.evaluate_constant(ieee_bound);},"Divide native settings changed");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(bind(real(7),real(0))),sql_value(c,"SELECT 7::DOUBLE / 0::DOUBLE")),
        "IEEE division follows the native kernel even with zero-error disabled");
    setting(c,"SET error_on_division_by_zero=true");setting(c,"SET ieee_floating_point_ops=false");
    for(auto mode:{EvalMode::Legacy,EvalMode::Try}){auto raw=planning_node<Divide>(real(1),real(2),mode);check(!raw->fail_on_error()&&raw->nullable(),"Divide overrides parent failOnError for TRY and Legacy");rejects([&]{lemo::bind_native_binary_arithmetic(c,raw);},mode==EvalMode::Legacy?"Spark legacy binary arithmetic":"native TRY arithmetic");}
    const auto strict_bound=bind(real(7),real(2));
    check(!ieee_bound->semantic_equals(*strict_bound),"identical division inputs with different native settings are not equivalent");
    rejects([&]{bind(integer(1),real(2));},"matching unannotated floating-point inputs");rejects([&]{compiler.evaluate_constant(bind(real(1),real(0)));},"zero");
    E missing=lit(d::Value(d::LogicalType::DOUBLE));check(compiler.evaluate_constant(bind(missing,real(0))).IsNull()&&compiler.evaluate_constant(bind(real(1),missing)).IsNull(),"native null/zero behavior");
    auto a=planning_node<AttributeReference>("a",d::LogicalType::DOUBLE),b=planning_node<AttributeReference>("b",d::LogicalType::DOUBLE);auto ordered=bind(a,b),swapped=bind(b,a);check(!ordered->can_commute()&&!ordered->semantic_equals(*swapped),"division is ordered and never granted Add/Multiply equivalence");
    auto stale=ordered->with_new_children({integer(1),b});check(stale->data_type()==d::LogicalType::INTEGER&&!stale->resolved(),"changed types retain only analysis facts");rejects([&]{compiler.compile(stale);},"requires a resolved expression");
    PlanningBorrow<const BinaryArithmetic> retained;
    {d::DuckDB producer_db(nullptr);d::Connection producer(producer_db);retained=lemo::bind_native_binary_arithmetic(producer,planning_node<Divide>(real(7),real(0)));}
    rejects([&]{compiler.evaluate_constant(retained);},"Divide native settings changed");
    setting(c,"SET ieee_floating_point_ops=true");
    check(d::Value::NotDistinctFrom(compiler.evaluate_constant(retained),sql_value(c,"SELECT 7::DOUBLE / 0::DOUBLE")),"default IEEE description restores after producer destruction");
    setting(c,"SET ieee_floating_point_ops=false");setting(c,"SET error_on_division_by_zero=false");
    check(compiler.evaluate_constant(bind(real(7),real(0))).IsNull(),"non-IEEE native NULL-on-zero setting is retained");
    rejects([&]{compiler.evaluate_constant(strict_bound);},"Divide native settings changed");
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{analysis_type_contract();source_rule_and_handoff();native_qualification();});analysis_type_concurrent();std::cout<<"Division source analysis and native contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
