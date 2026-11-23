#include "cspark/catalyst/analysis/parameters.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/analysis/cte_substitution.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/cte_operators.hpp"
#include "cspark/catalyst/plans/logical/command.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb.hpp>
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
using E=Expression::Ptr;using P=LogicalPlan::Ptr;
void check(bool ok,const char *s) {if(!ok)throw std::runtime_error(s);}
template<class Error,class F>void rejects(F f,const std::string &s){try{f();}catch(const Error &e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("missing error: "+s);}
E lit(int32_t i){return std::make_shared<Literal>(d::Value::INTEGER(i));}
E named(std::string n){return std::make_shared<NamedParameter>(std::move(n));}
P leaf(){return std::make_shared<LocalRelation>(LogicalPlan::Attributes{});}
std::shared_ptr<const Project> project(Expression::Children es){Project::ProjectList list;for(size_t i=0;i<es.size();++i)list.push_back(std::make_shared<Alias>(es[i],"c"+std::to_string(i)));return std::make_shared<Project>(std::move(list),leaf());}
E value(const P &p,size_t i=0){return dynamic_cast<const Alias &>(*dynamic_cast<const Project &>(*p).project_list().at(i)).child();}
class Checker final:public CheckAnalysis {protected:bool is_view(const std::vector<std::string>&)const override{throw UnsupportedAnalysisPath("parameter fixture has no view catalog");}};
class Supervisor final:public SupervisingCommand {
public:
    explicit Supervisor(P plan):plan_(std::move(plan)){}
    const P &supervised()const{return plan_;}
    Ptr with_transformed_supervised_plan(const std::function<Ptr(const Ptr&)> &f)const override{return std::make_shared<Supervisor>(f(plan_));}
    std::string node_name()const override{return "SupervisorFixture";}
    std::string arg_string(size_t)const override{return plan_->simple_string();}
    std::string code_arguments()const override{return plan_->as_code();}
    JsonFields json_fields()const override{return {};}
    std::vector<AnyPtr> inner_children()const override{return {plan_};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override{if(!e.empty())throw std::invalid_argument("no supervisor expressions");return std::make_shared<Supervisor>(plan_);}
    Ptr copy_with_children(Children c)const override{if(!c.empty())throw std::invalid_argument("supervisor is a leaf");return std::make_shared<Supervisor>(plan_);}
    bool same_parameters(const LogicalPlan&p)const override{return plan_->fast_equals(*static_cast<const Supervisor&>(p).plan_);}
    size_t parameter_hash()const override{return plan_->hash_code();}
private:const P plan_;
};
void descriptors_and_basic_binding(){
    BindParameters bind;auto a=lit(1),b=lit(2);auto query=project({named("p"),named("P")});
    auto frame=std::make_shared<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{a,b});
    check(!frame->resolved()&&frame->output().empty()&&frame->has_own_pattern(TreePattern::PARAMETERIZED_QUERY)&&frame->clone()->fast_equals(*frame),"permanent unresolved frame fields and copy");
    check(!frame->fast_equals(*std::make_shared<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{b,a})),"argument values participate in frame identity");
    auto changed=frame->transform_expressions_up([&](const E&e)->std::optional<E>{if(e==a)return lit(9);return {};});
    check(!frame->fast_equals(*changed)&&frame->arg_values()[0]==a,"argument expressions transform without mutating source frame");
    auto result=bind.apply(frame);check(value(result)==a&&value(result,1)==b,"exact case-sensitive named binding preserves supplied expression identity");
    Checker().check_analysis(result);
    auto parameter=std::make_shared<PosParameter>(50);check(parameter->name()=="_50"&&parameter->clone()->fast_equals(*parameter)&&!parameter->resolved()&&!parameter->foldable(),"raw positional offset is not argument index");
    rejects<std::logic_error>([&]{(void)parameter->data_type();},"unbound");rejects<std::logic_error>([&]{(void)parameter->nullable();},"unbound");
    auto positional=std::make_shared<PosParameterizedQuery>(project({parameter,std::make_shared<PosParameter>(3),std::make_shared<PosParameter>(3)}),LogicalPlan::Expressions{a,b,lit(3)});
    auto ordered=bind.apply(positional);check(value(ordered)==b&&value(ordered,1)==a&&value(ordered,2)==a,"sorted unique SQL positions, duplicate offset reuse, excess argument ignored");
    auto missing=project({named("other")});auto missing_frame=std::make_shared<NameParameterizedQuery>(missing,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    check(value(bind.apply(missing_frame))==value(missing),"missing name remains a marker for CheckAnalysis");
    auto unresolved=std::make_shared<NameParameterizedQuery>(query,std::vector<std::string>{"p"},LogicalPlan::Expressions{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"arg"})});
    check(bind.apply(unresolved)==unresolved,"unresolved argument waits");
    auto with=std::make_shared<UnresolvedWith>(query,UnresolvedWith::Relations{});
    auto cte_frame=std::make_shared<NameParameterizedQuery>(with,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    check(bind.apply(cte_frame)==cte_frame,"CTE substitution barrier retained");
    auto cte_body=std::make_shared<UnresolvedWith>(project({named("p")}),UnresolvedWith::Relations{
        {"unused",std::make_shared<SubqueryAlias>("unused",project({named("p")}))}});
    auto cte_query=std::make_shared<NameParameterizedQuery>(cte_body,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto substituted=CTESubstitution().apply(cte_query);auto bound_cte=bind.apply(substituted);
    check(!substituted->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH)&&
        !bound_cte->tree_pattern_bits().contains_pattern(TreePattern::PARAMETER),"real CTE substitution exposes definition and body parameters before binding");

    auto mismatch=std::make_shared<NameParameterizedQuery>(query,std::vector<std::string>{"p","P"},LogicalPlan::Expressions{a});
    rejects<CatalystInternalError>([&]{(void)bind.apply(mismatch);},"counts differ");
    auto analyzed=std::make_shared<PosParameterizedQuery>(query,LogicalPlan::Expressions{a});analyzed->set_analyzed();check(bind.apply(analyzed)==analyzed,"analysis-state protection");
    rejects<std::invalid_argument>([&]{(void)PosParameterizedQuery(query,{});},"nonempty");
}
void scopes_and_supervision(){
    BindParameters bind;MoveParameterizedQueriesDown move;auto a=lit(10),b=lit(20);
    auto sub=std::make_shared<ScalarSubquery>(project({named("p")}));
    auto outer=std::make_shared<NameParameterizedQuery>(project({sub}),std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto sub_result=std::dynamic_pointer_cast<const ScalarSubquery>(value(bind.apply(outer)));
    check(sub_result&&value(sub_result->plan())==a&&sub_result->expr_id()==sub->expr_id(),"explicit subquery recursion preserves scope identity");
    auto inner=std::make_shared<NameParameterizedQuery>(project({named("x")}),std::vector<std::string>{"x"},LogicalPlan::Expressions{named("supplied")});
    auto nested=std::make_shared<NameParameterizedQuery>(inner,std::vector<std::string>{"supplied"},LogicalPlan::Expressions{b});
    auto first=std::dynamic_pointer_cast<const NameParameterizedQuery>(bind.apply(nested));
    check(first&&first->arg_values()[0]==b&&dynamic_cast<const NamedParameter*>(value(first->child()).get()),"outer frame binds inner argument metadata but does not enter inner query");
    auto second=bind.apply(first);check(value(second)==b,"inner binding occurs at its own subsequent rule application");
    auto independent=std::make_shared<NameParameterizedQuery>(project({named("x")}),std::vector<std::string>{"x"},LogicalPlan::Expressions{a});
    auto siblings=std::make_shared<Union>(LogicalPlan::Children{independent,project({named("y")})});
    auto top=std::make_shared<NameParameterizedQuery>(siblings,std::vector<std::string>{"y"},LogicalPlan::Expressions{b});
    auto stopped=std::dynamic_pointer_cast<const Union>(bind.apply(top));
    check(stopped&&value(stopped->children()[0])==a&&dynamic_cast<const NamedParameter*>(value(stopped->children()[1]).get()),"exact source global stop: nested frame prevents later sibling outer binding");
    auto command=std::make_shared<Supervisor>(std::make_shared<Supervisor>(project({named("p")})));
    auto wrapped=std::make_shared<NameParameterizedQuery>(command,std::vector<std::string>{"p"},LogicalPlan::Expressions{a});
    auto moved=std::dynamic_pointer_cast<const Supervisor>(move.apply(wrapped));
    auto next=std::dynamic_pointer_cast<const Supervisor>(moved->supervised());
    auto hidden=std::dynamic_pointer_cast<const NameParameterizedQuery>(next->supervised());
    check(hidden&&hidden->arg_values()[0]==a&&bind.apply(moved)==moved,"nested leaf supervisors retain hidden parameter frame until supervised analysis");
    check(value(bind.apply(hidden))==a&&move.apply(outer)==outer,"ordinary query stays put; supervised producer later binds its own plan");
}
void arguments_and_errors(){
    BindParameters bind;Checker checker;auto q=project({named("p")});auto a=lit(1);
    auto column=std::make_shared<AttributeReference>("illegal",d::LogicalType::INTEGER);
    auto bad=std::make_shared<PosParameterizedQuery>(project({std::make_shared<PosParameter>(7)}),LogicalPlan::Expressions{a,std::make_shared<CreateArray>(Expression::Children{column})});
    try{(void)bind.apply(bad);throw std::runtime_error("invalid unused argument accepted");}catch(const AnalysisException&e){check(e.condition=="INVALID_SQL_ARG"&&e.sql_state=="42K08"&&e.parameters.at("name")=="_1","all args validated recursively, including unused args");}
    auto duplicate=std::make_shared<NameParameterizedQuery>(q,std::vector<std::string>{"p","p"},LogicalPlan::Expressions{column,a});
    check(value(bind.apply(duplicate))==a,"source zip-to-map last duplicate wins before argument validation");
    Origin origin;origin.line=8;origin.start_position=4;
    auto missing=CurrentOrigin::with_origin(origin,[]{return std::make_shared<PosParameter>(10);});
    auto partial=bind.apply(std::make_shared<PosParameterizedQuery>(project({std::make_shared<PosParameter>(7),missing}),LogicalPlan::Expressions{a}));
    try{checker.check_analysis(partial);throw std::runtime_error("unbound parameter accepted");}catch(const AnalysisException&e){check(e.condition=="UNBOUND_SQL_PARAMETER"&&e.sql_state=="42P02"&&e.parameters.at("name")=="_10"&&e.origin.line==origin.line&&!partial->analyzed(),"source unbound identity, raw offset name, Origin and no analysis success flag");}
    auto mixed=bind.apply(std::make_shared<NameParameterizedQuery>(project({named("p"),std::make_shared<PosParameter>(16)}),std::vector<std::string>{"p"},LogicalPlan::Expressions{a}));
    check(value(mixed)==a&&dynamic_cast<const PosParameter*>(value(mixed,1).get()),"marker families are not cross-bound");
    d::DuckDB database(nullptr);d::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto array=std::make_shared<CreateArray>(Expression::Children{lit(1),lit(2)});
    auto bound=bind.apply(std::make_shared<NameParameterizedQuery>(q,std::vector<std::string>{"p"},LogicalPlan::Expressions{array}));
    auto native=compiler.evaluate_constant(value(bound));auto expected=connection.Query("SELECT [1,2]")->Fetch();
    check(expected&&native==expected->GetValue(0,0),"permitted collection stays a complete expression evaluated by DuckDB");
    rejects<std::invalid_argument>([&]{(void)compiler.compile(named("unbound"));},"resolved expression");
}
}
int main(){try{descriptors_and_basic_binding();scopes_and_supervision();arguments_and_errors();std::cout<<"parameter contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
