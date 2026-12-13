#include "gtest_runner.hpp"
#include "lemo/catalyst/analysis/parameters.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/analysis/cte_substitution.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
namespace d=duckdb;
using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char *s) {if(!ok)throw std::runtime_error(s);}
template<class Error,class F>void rejects(F f,const std::string &s){try{f();}catch(const Error &e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("missing error: "+s);}
E lit(int32_t i){return make_node<Literal>(d::Value::INTEGER(i));}
E named(std::string n){return make_node<NamedParameter>(std::move(n));}
P leaf(){return make_node<LocalRelation>(LogicalPlan::Attributes{});}
PlanningBorrow<const Project> project(Expression::Children es){Project::ProjectList list;for(size_t i=0;i<es.size();++i)list.push_back(make_node<Alias>(es[i],"c"+std::to_string(i)));return make_node<Project>(std::move(list),leaf());}
E value(const P &p,size_t i=0){return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list()[i]).child();}
class Checker final:public lemo::execution::PlanningHeapObject,public CheckAnalysis {
    struct GCArgs{GCBase base;};friend struct lemo::catalyst::NodeFactory<Checker>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access,SubqueryValidationSettings{},CheckAnalysisSettings{})};}
public:Checker(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),CheckAnalysis(access,std::move(args.base)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);CheckAnalysis::Trace(v);}
protected:bool is_view(const std::vector<std::string> &)const override{throw UnsupportedAnalysisPath("parameter fixture has no view catalog");}};
class Supervisor final:public SupervisingCommand {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const LogicalPlan>> fields;};friend struct lemo::catalyst::NodeFactory<Supervisor>;static GCArgs prepare(PlanningOwnerAccess &access,P plan){auto origin=capture_origin();auto children=prepare_children(access,Children{});return {std::move(origin),std::move(children),{access.member(plan)}};}
public:Supervisor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SupervisingCommand(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}void Trace(cppgc::Visitor *v)const override{SupervisingCommand::Trace(v);fields_.Trace(v);}
    P supervised()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    Ptr with_transformed_supervised_plan(const std::function<Ptr(const Ptr&)> &f)const override{return make_node<Supervisor>(f(supervised()));}
    std::string node_name()const override{return "SupervisorFixture";}
    std::string arg_string(int32_t)const override{return supervised()->simple_string();}
    std::string code_arguments()const override{return supervised()->as_code();}
    JsonFields json_fields()const override{return {};}
    std::vector<AnyPtr> inner_children()const override{return {supervised()};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override{if(!e.empty())throw std::invalid_argument("no supervisor expressions");return make_node<Supervisor>(supervised());}
    Ptr copy_with_children(Children c)const override{if(!c.empty())throw std::invalid_argument("supervisor is a leaf");return make_node<Supervisor>(supervised());}
    bool same_parameters(const LogicalPlan&p)const override{return supervised()->fast_equals(*static_cast<const Supervisor&>(p).supervised());}
    size_t parameter_hash()const override{return supervised()->hash_code();}
private:PlanningFields<cppgc::Member<const LogicalPlan>> fields_;
};
void descriptors_and_basic_binding(){
    auto bind=make_node<BindParameters>();auto a=lit(1),b=lit(2);auto query=project({named("p"),named("P")});
    auto frame=make_node<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{a,b});
    check(!frame->resolved()&&frame->output().empty()&&frame->has_own_pattern(TreePattern::PARAMETERIZED_QUERY)&&frame->clone()->fast_equals(*frame),"permanent unresolved frame fields and copy");
    check(!frame->fast_equals(*make_node<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{b,a})),"argument values participate in frame identity");
    auto changed=frame->transform_expressions_up([&](const E&e)->std::optional<E>{if(e==a)return lit(9);return {};});
    check(!frame->fast_equals(*changed)&&frame->arg_values().at(0)==a,"argument expressions transform without mutating source frame");
    auto result=bind->apply(frame);check(value(result)==a&&value(result,1)==b,"exact case-sensitive named binding preserves supplied expression identity");
    make_node<Checker>()->check_analysis(result);
    auto parameter=make_node<PosParameter>(50);check(parameter->name()=="_50"&&parameter->clone()->fast_equals(*parameter)&&!parameter->resolved()&&!parameter->foldable(),"raw positional offset is not argument index");
    rejects<std::logic_error>([&]{(void)parameter->data_type();},"unbound");rejects<std::logic_error>([&]{(void)parameter->nullable();},"unbound");
    auto positional=make_node<PosParameterizedQuery>(project({parameter,make_node<PosParameter>(3),make_node<PosParameter>(3)}),LogicalPlan::Expressions{a,b,lit(3)});
    auto ordered=bind->apply(positional);check(value(ordered)==b&&value(ordered,1)==a&&value(ordered,2)==a,"sorted unique SQL positions, duplicate offset reuse, excess argument ignored");
    auto missing=project({named("other")});auto missing_frame=make_node<NameParameterizedQuery>(missing,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    check(value(bind->apply(missing_frame))==value(missing),"missing name remains a marker for CheckAnalysis");
    auto unresolved=make_node<NameParameterizedQuery>(query,std::vector<std::string>{"p"},LogicalPlan::Expressions{make_node<UnresolvedAttribute>(std::vector<std::string>{"arg"})});
    check(bind->apply(unresolved)==unresolved,"unresolved argument waits");
    auto with=make_node<UnresolvedWith>(query,UnresolvedWith::Relations{});
    auto cte_frame=make_node<NameParameterizedQuery>(with,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    check(bind->apply(cte_frame)==cte_frame,"CTE substitution barrier retained");
    auto cte_body=make_node<UnresolvedWith>(project({named("p")}),UnresolvedWith::Relations{
        {"unused",make_node<SubqueryAlias>("unused",project({named("p")}))}});
    auto cte_query=make_node<NameParameterizedQuery>(cte_body,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto substituted=make_node<CTESubstitution>()->apply(cte_query);auto bound_cte=bind->apply(substituted);
    check(!substituted->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH)&&
        !bound_cte->tree_pattern_bits().contains_pattern(TreePattern::PARAMETER),"real CTE substitution exposes definition and body parameters before binding");

    auto mismatch=make_node<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{a});
    rejects<CatalystInternalError>([&]{(void)bind->apply(mismatch);},"counts differ");
    auto analyzed=make_node<PosParameterizedQuery>(query,LogicalPlan::Expressions{a});analyzed->set_analyzed();check(bind->apply(analyzed)==analyzed,"analysis-state protection");
    rejects<std::invalid_argument>([&]{(void)make_node<PosParameterizedQuery>(query,LogicalPlan::Expressions{});},"nonempty");
}
void scopes_and_supervision(){
    auto bind=make_node<BindParameters>();auto move=make_node<MoveParameterizedQueriesDown>();auto a=lit(10),b=lit(20);
    auto sub=make_node<ScalarSubquery>(project({named("p")}));
    auto outer=make_node<NameParameterizedQuery>(project({sub}),std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto sub_result=CurrentAccess::get().cast<const ScalarSubquery>(value(bind->apply(outer)));
    check(sub_result&&value(sub_result->plan())==a&&sub_result->expr_id()==sub->expr_id(),"explicit subquery recursion preserves scope identity");
    auto inner=make_node<NameParameterizedQuery>(project({named("x")}),std::vector<std::string>{"x"},LogicalPlan::Expressions{named("supplied")});
    auto nested=make_node<NameParameterizedQuery>(inner,std::vector<std::string>{"supplied"},LogicalPlan::Expressions{b});
    auto first=CurrentAccess::get().cast<const NameParameterizedQuery>(bind->apply(nested));
    check(first&&first->arg_values().at(0)==b&&CurrentAccess::get().cast<const NamedParameter>(value(first->child())),"outer frame binds inner argument metadata but does not enter inner query");
    auto second=bind->apply(first);check(value(second)==b,"inner binding occurs at its own subsequent rule application");
    auto independent=make_node<NameParameterizedQuery>(project({named("x")}),std::vector<std::string>{"x"},LogicalPlan::Expressions{a});
    auto siblings=make_node<Union>(LogicalPlan::Children{independent,project({named("y")})});
    auto top=make_node<NameParameterizedQuery>(siblings,std::vector<std::string>{"y"},LogicalPlan::Expressions{b});
    auto stopped=CurrentAccess::get().cast<const Union>(bind->apply(top));
    check(stopped&&value(stopped->children()[0])==a&&CurrentAccess::get().cast<const NamedParameter>(value(stopped->children()[1])),"exact source global stop: nested frame prevents later sibling outer binding");
    auto command=make_node<Supervisor>(make_node<Supervisor>(project({named("p")})));
    auto wrapped=make_node<NameParameterizedQuery>(command,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto moved=CurrentAccess::get().cast<const Supervisor>(move->apply(wrapped));
    auto next=CurrentAccess::get().cast<const Supervisor>(moved->supervised());
    auto hidden=CurrentAccess::get().cast<const NameParameterizedQuery>(next->supervised());
    check(hidden&&hidden->arg_values().at(0)==a&&bind->apply(moved)==moved,"nested leaf supervisors retain hidden parameter frame until supervised analysis");
    check(value(bind->apply(hidden))==a&&move->apply(outer)==outer,"ordinary query stays put; supervised producer later binds its own plan");
}
void arguments_and_errors(){
    auto bind=make_node<BindParameters>();auto checker=make_node<Checker>();auto q=project({named("p")});auto a=lit(1);
    auto column=make_node<AttributeReference>("illegal",d::LogicalType::INTEGER);
    auto bad=make_node<PosParameterizedQuery>(project({make_node<PosParameter>(7)}),LogicalPlan::Expressions{a,make_node<CreateArray>(Expression::Children{column})});
    try{(void)bind->apply(bad);throw std::runtime_error("invalid unused argument accepted");}catch(const AnalysisException&e){check(e.condition=="INVALID_SQL_ARG"&&e.sql_state=="42K08"&&e.parameters.at("name")=="_1","all args validated recursively, including unused args");}
    auto duplicate=make_node<NameParameterizedQuery>(q,std::vector<std::string>{"p","p"},LogicalPlan::Expressions{column,a});
    check(value(bind->apply(duplicate))==a,"source zip-to-map last duplicate wins before argument validation");
    Origin origin;origin.line=8;origin.start_position=4;
    auto missing=CurrentOrigin::with_origin(origin,[]{return make_node<PosParameter>(10);});
    auto partial=bind->apply(make_node<PosParameterizedQuery>(project({make_node<PosParameter>(7),missing}),LogicalPlan::Expressions{a}));
    try{checker->check_analysis(partial);throw std::runtime_error("unbound parameter accepted");}catch(const AnalysisException&e){check(e.condition=="UNBOUND_SQL_PARAMETER"&&e.sql_state=="42P02"&&e.parameters.at("name")=="_10"&&e.origin.line==origin.line&&!partial->analyzed(),"source unbound identity, raw offset name, Origin and no analysis success flag");}
    auto mixed=bind->apply(make_node<NameParameterizedQuery>(project({named("p"),make_node<PosParameter>(16)}),std::vector<std::string>{"p"},LogicalPlan::Expressions{a}));
    check(value(mixed)==a&&CurrentAccess::get().cast<const PosParameter>(value(mixed,1)),"marker families are not cross-bound");
    d::DuckDB database(nullptr);d::Connection connection(database);lemo::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto array=make_node<CreateArray>(Expression::Children{lit(1),lit(2)});
    auto bound=bind->apply(make_node<NameParameterizedQuery>(q,std::vector<std::string>{"p"},LogicalPlan::Expressions{array}));
    auto native=compiler.evaluate_constant(value(bound));
    const auto expected=d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1),d::Value::INTEGER(2)});
    check(native==expected,"permitted collection stays a complete expression evaluated by DuckDB");
    rejects<std::invalid_argument>([&]{(void)compiler.compile(named("unbound"));},"resolved expression");
}
}

TEST(CatalystParameters, DescriptorsAndBasicBinding) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { descriptors_and_basic_binding(); });
}

TEST(CatalystParameters, ScopesAndSupervision) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { scopes_and_supervision(); });
}

TEST(CatalystParameters, ArgumentsAndErrors) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { arguments_and_errors(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
