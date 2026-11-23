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
using namespace cspark::catalyst;namespace d=duckdb;using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char*m){if(!ok)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&text){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
template<class T,class U>auto as(const std::shared_ptr<U>&p){auto r=std::dynamic_pointer_cast<const T>(p);check(bool(r),"unexpected Stack coercion shape");return r;}
E lit(d::Value v){return std::make_shared<Literal>(std::move(v));}E integer(int v){return lit(d::Value::INTEGER(v));}E real(double v){return lit(d::Value::DOUBLE(v));}E text(std::string v){return lit(d::Value(std::move(v)));}E null(){return lit(d::Value(d::LogicalType::SQLNULL));}
P project(E e){return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(std::move(e),"s")},std::make_shared<OneRowRelation>());}E value(const P&p){return as<Alias>(as<Project>(p)->project_list()[0])->child();}
class Batch final:public RuleExecutor<LogicalPlan>{
public:explicit Batch(std::shared_ptr<const StackCoercion>r):rule_(std::move(r)){}
protected:std::string name()const override{return "StackCoercionSourceBatch";}std::vector<RuleExecutor<LogicalPlan>::Batch>batches()const override{return {{"Resolution",fixed_point(3,true,"stackCoercionTestMaxIterations"),{rule_}}};}
private:std::shared_ptr<const StackCoercion>rule_;
};
void source_cases_and_generate(){
    d::DuckDB db(nullptr);d::Connection connection(db);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));int binds=0;auto helper=std::make_shared<StackTypeCoercion>([&](const auto&s){++binds;return compiler.bind_stack(s);});auto rule=std::make_shared<StackCoercion>(helper,true);Batch batch(rule);
    const auto I=d::LogicalType::INTEGER,D=d::LogicalType::DOUBLE,S=d::LogicalType::VARCHAR,N=d::LogicalType::SQLNULL;
    struct Case{Expression::Children children;std::vector<d::LogicalType>types;};
    auto count=cspark::bind_native_binary_arithmetic(connection,std::make_shared<Subtract>(integer(3),integer(1)));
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
    for(const auto &c:cases){binds=0;auto original=std::make_shared<Stack>(c.children);auto input=project(original);const TreeNodeTag<int>tag{"stack_coercion"};input->set_tag_value(tag,8);auto result=batch.execute(input);auto stack=as<Stack>(value(result));check(binds==1&&stack->binding_matches_input()&&stack->resolved(),"native control evaluated once at first exact NULL and reused across fixed point");check(stack->children()[0]==original->children()[0],"source control expression retained by identity");
        for(size_t i=1;i<stack->children().size();++i){check(stack->children()[i]->data_type()==c.types[i-1],"source column target type");if(original->children()[i]->data_type().id()==d::LogicalTypeId::SQLNULL){auto literal=as<Literal>(stack->children()[i]);check(literal->value().IsNull()&&!dynamic_cast<const Cast*>(literal.get()),"source produces typed Literal, never Cast");if(c.types[i-1].id()!=d::LogicalTypeId::SQLNULL){auto actual=compiler.evaluate_constant(literal);auto expected=connection.Query("SELECT CAST(NULL AS "+c.types[i-1].ToString()+")");check(!expected->HasError(),"typed NULL SQL oracle");auto rows=expected->Fetch();check(actual.type()==rows->GetValue(0,0).type()&&actual.IsNull(),"typed literal runs through native evaluator");}}else check(stack->children()[i]==original->children()[i],"non-NULL operands untouched");}
        check(value(input)==original&&result->get_tag_value(tag)==8&&as<Alias>(as<Project>(result)->project_list()[0])->expr_id()==as<Alias>(as<Project>(input)->project_list()[0])->expr_id(),"original tree, tags, outer identity retained");check(batch.execute(result)->fast_equals(*result)&&binds==1,"stable native row fact prevents repeated evaluation");
    }
    auto raw=std::make_shared<Stack>(Expression::Children{integer(2),null(),text("a"),integer(1),null()});auto pending=std::make_shared<Generate>(raw,std::vector<int32_t>{},true,std::optional<std::string>("q"),LogicalPlan::Attributes{},std::make_shared<OneRowRelation>());auto typed=as<Generate>(rule->apply(pending));check(typed->generator()->resolved()&&!typed->resolved(),"real Generate waits for output schema after coercion");auto resolved=as<Generate>(ResolveGenerate().apply(typed));check(resolved->resolved()&&resolved->generator_output().size()==2&&resolved->generator_output()[0]->data_type()==I&&resolved->generator_output()[1]->data_type()==S&&resolved->generator_output()[0]->nullable()&&resolved->outer()&&resolved->qualifier()==std::optional<std::string>("q"),"real ResolveGenerate consumes native-typed Stack schema and plan options");
    CombinedTypeCoercionRule combined({std::make_shared<StackCoercion>(helper)});check(as<Stack>(value(combined.apply(project(raw))))->resolved(),"production Combined consumes original transform without test-only ID");rejects([&]{compiler.compile(resolved->generator());},"Unsupported Catalyst expression");
}
void lazy_guards_and_errors(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));int binds=0;StackTypeCoercion helper([&](const auto&s){++binds;return compiler.bind_stack(s);});
    auto bad=compiler.bind_cast(std::make_shared<Cast>(text("bad"),d::LogicalType::INTEGER));
    auto no_null=std::make_shared<Stack>(Expression::Children{bad,integer(1)});check(helper.apply(no_null)==no_null&&binds==0,"no NULL pattern must not evaluate even a fallible control");
    auto typed_null=std::make_shared<Stack>(Expression::Children{bad,lit(d::Value(d::LogicalType::INTEGER))});check(helper.apply(typed_null)==typed_null&&binds==0,"already typed NULL does not request native control");
    d::LogicalType alias_type(d::LogicalType::SQLNULL);alias_type=alias_type.WithAlias("NullDomainFixture");auto alias_null=std::make_shared<Stack>(Expression::Children{bad,lit(d::Value(alias_type))});check(helper.apply(alias_null)==alias_null&&binds==0,"aliased SQLNULL is not the exact source NullType and does not force control");
    auto attribute=std::make_shared<AttributeReference>("n",d::LogicalType::SQLNULL);auto nonliteral=std::make_shared<Stack>(Expression::Children{bad,attribute});check(helper.apply(nonliteral)==nonliteral&&binds==0,"nonliteral SQLNULL is not the exact source pattern");
    auto matched=std::make_shared<Stack>(Expression::Children{bad,null()});rejects([&]{helper.apply(matched);},"bad");check(binds==1,"all NULL column still forces source lazy findDataType");
    auto wrongtype=std::make_shared<Stack>(Expression::Children{lit(d::Value::BIGINT(2)),null()});check(helper.apply(wrongtype)==wrongtype,"row parameter is exact INTEGER, not auto-cast");
    auto nonfoldable=std::make_shared<Stack>(Expression::Children{std::make_shared<AttributeReference>("rows",d::LogicalType::INTEGER),null()});check(helper.apply(nonfoldable)==nonfoldable,"nonfoldable rows do not bind");
    auto empty=std::make_shared<Stack>(Expression::Children{});auto arity=std::make_shared<Stack>(Expression::Children{integer(1)});check(helper.apply(empty)==empty&&helper.apply(arity)==arity,"empty and no-value forms do not demand control facts");
    auto shared=std::make_shared<StackTypeCoercion>([&](const auto&s){return compiler.bind_stack(s);});StackCoercion rule(shared,true);auto waiting=project(std::make_shared<Stack>(Expression::Children{integer(1),std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"v"}),null()}));check(rule.apply(waiting)->fast_equals(*waiting),"Stack children wait before helper");
    auto raw=std::make_shared<Stack>(Expression::Children{integer(2),null(),integer(1)});auto analyzed=project(raw);analyzed->set_analyzed();check(rule.apply(analyzed)==analyzed,"analyzed subtree skipped");
    auto prebound=compiler.bind_stack(raw);auto typed=as<Stack>(StackTypeCoercion().apply(prebound));check(typed->resolved()&&typed->num_rows()==2,"valid prebound control needs no callback");rejects([&]{StackTypeCoercion().apply(raw);},"binding unavailable");
    StackTypeCoercion null_binder([](const auto&)->std::shared_ptr<const Stack>{return {};});rejects([&]{null_binder.apply(raw);},"incompatible descriptor");
    StackTypeCoercion untouched([](const auto&s){return s;});rejects([&]{untouched.apply(raw);},"incompatible descriptor");
    StackTypeCoercion changed([&](const auto&s){auto children=s->children();children[0]=integer(3);return compiler.bind_stack(std::make_shared<Stack>(children));});rejects([&]{changed.apply(raw);},"changed source children");
    for(E rows:{integer(0),integer(-1),lit(d::Value(d::LogicalType::INTEGER))})rejects([&]{helper.apply(std::make_shared<Stack>(Expression::Children{rows,null()}));},"invalid-row NULL diagnostic domain is not qualified");
    auto huge=as<Stack>(helper.apply(std::make_shared<Stack>(Expression::Children{integer(std::numeric_limits<int32_t>::max()),null(),integer(1)})));check(huge->num_fields()==1&&huge->resolved(),"INT_MAX control produces metadata only, no generated rows allocation");
}
void annotations_and_lifetime(){
    d::DuckDB db(nullptr);d::Connection c(db);cspark::CatalystExpressionCompiler compiler(c,AttributeSeq({}));auto schema=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto annotation=TypeAnnotations::struct_type(schema,{{"x",d::LogicalType::INTEGER,false,MetadataBuilder().put("source",int64_t(1)).build(),{}}});auto actual=std::make_shared<Literal>(d::Value::STRUCT({{"x",d::Value::INTEGER(4)}}),annotation);auto raw=std::make_shared<Stack>(Expression::Children{integer(2),null(),actual});StackTypeCoercion helper([&](const auto&s){return compiler.bind_stack(s);});auto result=as<Stack>(helper.apply(raw));check(result->children()[2]==actual&&same_type_annotations(result->children()[1]->type_annotations(),annotation)&&compiler.evaluate_constant(result->children()[1]).IsNull(),"typed complex NULL inherits original first non-NULL column annotations, native literal executes");
    std::shared_ptr<const Stack> description;{d::DuckDB old(nullptr);d::Connection connection(old);cspark::CatalystExpressionCompiler binder(connection,AttributeSeq({}));description=as<Stack>(StackTypeCoercion([&](const auto&s){return binder.bind_stack(s);}).apply(std::make_shared<Stack>(Expression::Children{integer(2),null(),integer(1)})));}check(description->resolved()&&description->num_rows()==2&&compiler.evaluate_constant(description->children()[1]).IsNull(),"native description and row facts survive producer instance without binder closure");
    Expression::Rule transform;{auto h=std::make_shared<StackTypeCoercion>([&](const auto&s){return compiler.bind_stack(s);});transform=StackCoercion(h,true).transform();}check(transform(raw).has_value(),"transform owns helper lifetime");
}
} // namespace
int main(){try{source_cases_and_generate();lazy_guards_and_errors();annotations_and_lifetime();std::cout<<"Stack type coercion contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
