#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "cspark/native_planning/planning_connection.hpp"
#include "cspark/catalyst/analysis/stack_type_coercion.hpp"
#include "cspark/catalyst/analysis/resolve_generate.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <limits>
namespace {
using namespace cspark::catalyst;namespace d=duckdb;
using cspark::test::planning_node;using cspark::test::planning_cast;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char*m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&text){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
template<class T,class U>auto as(const PlanningBorrow<U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected Stack coercion shape");return r;}
E lit(d::Value v){return planning_node<Literal>(std::move(v));}E integer(int v){return lit(d::Value::INTEGER(v));}E real(double v){return lit(d::Value::DOUBLE(v));}E text(std::string v){return lit(d::Value(std::move(v)));}E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return planning_node<Project>(Project::ProjectList{planning_node<Alias>(std::move(e),"s")},planning_node<OneRowRelation>());}E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
class Batch final:public RuleExecutor<LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const StackCoercion>> fields;};friend struct cspark::catalyst::NodeFactory<Batch>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const StackCoercion> rule){return {{access.member(rule)}};}
public:Batch(PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:std::string name()const override{return "StackCoercionSourceBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{auto access=CurrentAccess::get();return {{"Resolution",fixed_point(3,true,"stackCoercionTestMaxIterations"),{access.local(fields_.get<0>())}}};}
private:PlanningFields<cppgc::Member<const StackCoercion>> fields_;
};
class BindCount final:public cspark::execution::PlanningHeapObject {
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<BindCount>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:BindCount(PlanningOwnerAccess &access,GCArgs &&)noexcept:PlanningHeapObject(access){}mutable int value=0;
};
StackTypeCoercion::Binder stack_binder(const cspark::NativePlanningConnection &owner,PlanningBorrow<const BindCount> count={}){
    auto access=CurrentAccess::get();using Capture=std::tuple<QualifiedNative<cspark::NativePlanningConnection>,PlanningBorrow<const BindCount>>;
    return StackTypeCoercion::Binder::make(access,Capture{qualify_native(owner),count},[](PlanningOwnerAccess &,const Capture &values,const PlanningBorrow<const Stack> &s)->PlanningBorrow<const Stack>{if(std::get<1>(values))++std::get<1>(values)->value;cspark::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),AttributeSeq({}));return compiler.bind_stack(s);});
}
void source_cases_and_generate(){
    d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &connection=*owner.get();auto access=CurrentAccess::get();cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));auto observations=planning_node<BindCount>();auto &binds=observations->value;auto helper=planning_node<StackTypeCoercion>(stack_binder(owner,observations));auto rule=planning_node<StackCoercion>(helper,true);auto batch=planning_node<Batch>(rule);
    const auto I=d::LogicalType::INTEGER,D=d::LogicalType::DOUBLE,S=d::LogicalType::VARCHAR,N=d::LogicalType::SQLNULL;
    struct Case{Expression::Children children;std::vector<d::LogicalType>types;};
    auto count=cspark::bind_native_binary_arithmetic(connection,planning_node<Subtract>(integer(3),integer(1)));
    std::vector<Case>cases{
        {{integer(3),integer(1),integer(2),null()},{I,I,I}},
        {{integer(3),real(1),null(),real(3)},{D,D,D}},
        {{integer(3),null(),text("2"),text("3")},{S,S,S}},
        {{integer(3),null(),null(),null()},{N,N,N}},
        {{integer(2),integer(1),text("2"),null(),null()},{I,S,I,S}},
        {{integer(2),integer(1),null(),null(),text("2")},{I,S,I,S}},
        {{integer(2),null(),integer(1),text("2"),null()},{S,I,S,I}},
        {{integer(2),null(),null(),integer(1),text("2")},{I,S,I,S}},
        {{count,integer(1),text("2"),null(),null()},{I,S,I,S}}
    };
    for(const auto &c:cases){binds=0;auto original=planning_node<Stack>(c.children);auto input=project(original);const TreeNodeTag<int>tag{"stack_coercion"};input->set_tag_value(tag,8);auto result=batch->execute(input);auto stack=as<Stack>(value(result));check(binds==1&&stack->binding_matches_input()&&stack->resolved(),"native control evaluated once at first exact NULL and reused across fixed point");check(stack->children()[0]==original->children()[0],"source control expression retained by identity");
        for(size_t i=1;i<stack->children().size();++i){check(stack->children()[i]->data_type()==c.types[i-1],"source column target type");if(original->children()[i]->data_type().id()==d::LogicalTypeId::SQLNULL){auto literal=as<Literal>(stack->children()[i]);check(literal->value().IsNull()&&!dynamic_cast<const Cast*>((&*literal)),"source produces typed Literal, never Cast");if(c.types[i-1].id()!=d::LogicalTypeId::SQLNULL){auto actual=compiler.evaluate_constant(literal);auto expected=connection.Query("SELECT CAST(NULL AS "+c.types[i-1].ToString()+")");check(!expected->HasError(),"typed NULL SQL oracle");auto rows=expected->Fetch();check(actual.type()==rows->GetValue(0,0).type()&&actual.IsNull(),"typed literal runs through native evaluator");}}else check(stack->children()[i]==original->children()[i],"non-NULL operands untouched");}
        check(value(input)==original&&result->get_tag_value(tag)==8&&as<Alias>(as<Project>(result)->project_list()[0])->expr_id()==as<Alias>(as<Project>(input)->project_list()[0])->expr_id(),"original tree, tags, outer identity retained");check(batch->execute(result)->fast_equals(*result)&&binds==1,"stable native row fact prevents repeated evaluation");
    }
    auto raw=planning_node<Stack>(Expression::Children{integer(2),null(),text("a"),integer(1),null()});auto pending=planning_node<Generate>(raw,std::vector<int32_t>{},true,std::optional<std::string>("q"),LogicalPlan::Attributes{},planning_node<OneRowRelation>());auto typed=as<Generate>(rule->apply(pending));check(typed->generator()->resolved()&&!typed->resolved(),"real Generate waits for output schema after coercion");auto resolved=as<Generate>(planning_node<ResolveGenerate>()->apply(typed));check(resolved->resolved()&&resolved->generator_output().size()==2&&resolved->generator_output()[0]->data_type()==I&&resolved->generator_output()[1]->data_type()==S&&resolved->generator_output()[0]->nullable()&&resolved->outer()&&resolved->qualifier()==std::optional<std::string>("q"),"real ResolveGenerate consumes native-typed Stack schema and plan options");
    auto combined=planning_node<CombinedTypeCoercionRule>(CombinedTypeCoercionRule::Rules{planning_node<StackCoercion>(helper)});check(as<Stack>(value(combined->apply(project(raw))))->resolved(),"production Combined consumes original transform without test-only ID");rejects([&]{compiler.compile(resolved->generator());},"Unsupported Catalyst expression");
}
void lazy_guards_and_errors(){
    d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto observations=planning_node<BindCount>();auto &binds=observations->value;auto helper=planning_node<StackTypeCoercion>(stack_binder(owner,observations));
    auto bad=compiler.bind_cast(planning_node<Cast>(text("bad"),d::LogicalType::INTEGER));
    auto no_null=planning_node<Stack>(Expression::Children{bad,integer(1)});check(helper->apply(no_null)==no_null&&binds==0,"no NULL pattern must not evaluate even a fallible control");
    auto typed_null=planning_node<Stack>(Expression::Children{bad,lit(d::Value(d::LogicalType::INTEGER))});check(helper->apply(typed_null)==typed_null&&binds==0,"already typed NULL does not request native control");
    d::LogicalType alias_type(d::LogicalType::SQLNULL);alias_type=alias_type.WithAlias("NullDomainFixture");auto alias_null=planning_node<Stack>(Expression::Children{bad,lit(d::Value(alias_type))});check(helper->apply(alias_null)==alias_null&&binds==0,"aliased SQLNULL is not the exact source NullType and does not force control");
    auto attribute=planning_node<AttributeReference>("n",d::LogicalType::SQLNULL);auto nonliteral=planning_node<Stack>(Expression::Children{bad,attribute});check(helper->apply(nonliteral)==nonliteral&&binds==0,"nonliteral SQLNULL is not the exact source pattern");
    auto matched=planning_node<Stack>(Expression::Children{bad,null()});rejects([&]{helper->apply(matched);},"bad");check(binds==1,"all NULL column still forces source lazy findDataType");
    auto wrongtype=planning_node<Stack>(Expression::Children{lit(d::Value::BIGINT(2)),null()});check(helper->apply(wrongtype)==wrongtype,"row parameter is exact INTEGER, not auto-cast");
    auto nonfoldable=planning_node<Stack>(Expression::Children{planning_node<AttributeReference>("rows",d::LogicalType::INTEGER),null()});check(helper->apply(nonfoldable)==nonfoldable,"nonfoldable rows do not bind");
    auto empty=planning_node<Stack>(Expression::Children{});auto arity=planning_node<Stack>(Expression::Children{integer(1)});check(helper->apply(empty)==empty&&helper->apply(arity)==arity,"empty and no-value forms do not demand control facts");
    auto shared=planning_node<StackTypeCoercion>(stack_binder(owner));auto rule=planning_node<StackCoercion>(shared,true);auto waiting=project(planning_node<Stack>(Expression::Children{integer(1),planning_node<UnresolvedAttribute>(std::vector<std::string>{"v"}),null()}));check(rule->apply(waiting)->fast_equals(*waiting),"Stack children wait before helper");
    auto raw=planning_node<Stack>(Expression::Children{integer(2),null(),integer(1)});auto analyzed=project(raw);analyzed->set_analyzed();check(rule->apply(analyzed)==analyzed,"analyzed subtree skipped");
    auto prebound=compiler.bind_stack(raw);auto typed=as<Stack>(planning_node<StackTypeCoercion>()->apply(prebound));check(typed->resolved()&&typed->num_rows()==2,"valid prebound control needs no callback");rejects([&]{planning_node<StackTypeCoercion>()->apply(raw);},"binding unavailable");
    auto null_binder=planning_node<StackTypeCoercion>(StackTypeCoercion::Binder::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Stack> &)->PlanningBorrow<const Stack>{return {};}));rejects([&]{null_binder->apply(raw);},"incompatible descriptor");
    auto untouched=planning_node<StackTypeCoercion>(StackTypeCoercion::Binder::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Stack> &s)->PlanningBorrow<const Stack>{return s;}));rejects([&]{untouched->apply(raw);},"incompatible descriptor");
    auto changed=planning_node<StackTypeCoercion>(StackTypeCoercion::Binder::make(access,qualify_native(owner),[](PlanningOwnerAccess &,const QualifiedNative<cspark::NativePlanningConnection> &value,const PlanningBorrow<const Stack> &s)->PlanningBorrow<const Stack>{auto children=s->children().to_vector();children[0]=integer(3);cspark::CatalystExpressionCompiler compiler(*value.get().get(),AttributeSeq({}));return compiler.bind_stack(planning_node<Stack>(children));}));rejects([&]{changed->apply(raw);},"changed source children");
    for(E rows:{integer(0),integer(-1),lit(d::Value(d::LogicalType::INTEGER))})rejects([&]{helper->apply(planning_node<Stack>(Expression::Children{rows,null()}));},"invalid-row NULL diagnostic domain is not qualified");
    auto huge=as<Stack>(helper->apply(planning_node<Stack>(Expression::Children{integer(std::numeric_limits<int32_t>::max()),null(),integer(1)})));check(huge->num_fields()==1&&huge->resolved(),"INT_MAX control produces metadata only, no generated rows allocation");
}
void annotations_and_lifetime(){
    d::DuckDB db(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &c=*owner.get();auto access=CurrentAccess::get();cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto schema=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto annotation=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,false,MetadataBuilder().put("source",int64_t(1)).build(),{}}});auto actual=planning_node<Literal>(d::Value::STRUCT({{"x",d::Value::INTEGER(4)}}),annotation);auto raw=planning_node<Stack>(Expression::Children{integer(2),null(),actual});auto helper=planning_node<StackTypeCoercion>(stack_binder(owner));auto result=as<Stack>(helper->apply(raw));check(result->children()[2]==actual&&same_type_annotations(result->children()[1]->type_annotations(),annotation)&&compiler.evaluate_constant(result->children()[1]).IsNull(),"typed complex NULL inherits original first non-NULL column annotations, native literal executes");
    Expression::Rule transform;{auto h=planning_node<StackTypeCoercion>(stack_binder(owner));transform=planning_node<StackCoercion>(h,true)->transform();}check(transform(raw).has_value(),"transform owns helper lifetime");
}
void producer_lifetime(){
    cspark::execution::PlanningHeapHost host;cspark::execution::PlanningRoot<const Stack> description;std::weak_ptr<d::Connection> producer;
    {d::DuckDB old(nullptr);host.invoke([&](PlanningOwnerAccess &access){auto owner=cspark::NativePlanningConnection::create(std::make_unique<d::Connection>(old));producer=owner.get();description=access.export_root(as<Stack>(planning_node<StackTypeCoercion>(stack_binder(owner))->apply(planning_node<Stack>(Expression::Children{integer(2),null(),integer(1)}))));});host.collect();check(producer.expired(),"Stack native description releases producer Connection after owner-frame collection");}
    host.invoke([&](PlanningOwnerAccess &access){d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto value=access.borrow(description);check(value->resolved()&&value->num_rows()==2&&compiler.evaluate_constant(value->children()[1]).IsNull(),"native description and row facts survive producer instance without binder closure");});
    description.reset();host.collect();host.close();
}

} // namespace
int main(){try{cspark::test::initialize_planner_conf();cspark::test::physical::owner_run([]{source_cases_and_generate();lazy_guards_and_errors();annotations_and_lifetime();});producer_lifetime();std::cout<<"Stack type coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
