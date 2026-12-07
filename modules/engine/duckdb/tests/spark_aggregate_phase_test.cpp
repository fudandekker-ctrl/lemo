#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=lemo::catalyst; namespace e=lemo::execution; namespace a=e::aggregate; namespace d=duckdb;
using Request=a::AggregateExecRequest; using Expr=c::Expression::Ptr;
using lemo::test::planning_node;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
auto attribute(const char *name,const d::LogicalType &type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type);}
d::unique_ptr<d::LogicalOperator> input(d::Connection &con,const std::string &sql){
    auto statements=con.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&]{d::Planner planner(*con.context);planner.CreatePlan(std::move(statements.at(0)));result=std::move(planner.plan);});return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){
    plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;
}
auto node(Request request){return planning_node<a::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,
    request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,
    request.initial_input_buffer_offset,request.result_expressions,request.child);}
class Backend final:public e::SparkPlannerBackend {
    using Nodes=std::vector<cppgc::Member<const a::SortAggregateExec>>;
    struct GCArgs{std::tuple<Nodes> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{Nodes{}}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(Request request)const override{auto value=node(std::move(request));fields_.get<0>().push_back(c::CurrentAccess::get().member(value));return value;}
    std::vector<Request> phases()const{auto access=c::CurrentAccess::get();std::vector<Request> result;
        for(const auto &member:fields_.get<0>()){auto value=access.local(member);result.push_back({value->required_child_distribution_expressions(),value->is_streaming(),value->num_shuffle_partitions(),value->grouping_expressions(),value->aggregate_expressions(),value->aggregate_attributes(),value->initial_input_buffer_offset(),value->result_expressions(),value->child()});}return result;}
    Expr normalize_key(const Expr &key)const override{return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const Expr &)const override{throw std::logic_error("unused fixture default");}
    bool hash_key_supported(const Expr &)const override{throw std::logic_error("unused fixture hash");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused fixture ordering");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{throw std::logic_error("unused fixture hints");}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Nodes> fields_;
};
struct Plans {
    e::PlanningBorrow<const Backend> backend=planning_node<Backend>();
    a::AggUtils planner(){return a::AggUtils(backend);}
    auto phases()const{return backend->phases();}
    void assign(std::vector<Request> values){for(auto &value:values)backend->make_aggregate(std::move(value));}
    auto compile(d::Connection &con,const std::string &sql,lemo::NativeAggregateDistinctInput domain=lemo::NativeAggregateDistinctInput::NoDistinct){
        auto plan=input(con,sql);uint64_t index=1000;
        for(const auto &phase:phases()){plan=lemo::compile_native_aggregate_phase(con,phase,std::move(plan),
            {d::TableIndex(index++),d::TableIndex(index++),d::TableIndex(index++),d::TableIndex(index++)},domain);}return plan;
    }
};
void run(){
    d::DuckDB database(nullptr);d::Connection con(database);
    auto k=attribute("k"),v=attribute("v");
    auto leaf=planning_node<e::PlanLater>(planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k,v}));
    auto count=lemo::bind_native_count(con,v)->to_aggregate_expression(false,c::Literal::true_literal());
    auto sum=lemo::bind_native_sum(con,v)->to_aggregate_expression();
    auto star=lemo::bind_native_count_star(con)->to_aggregate_expression();
    const auto output=[](const auto &aggregate,const char *name){return planning_node<c::Alias>(aggregate->result_attribute(),name);};
    Plans normal;normal.planner().plan_aggregate_without_distinct({}, {count,sum,star}, {output(count,"n"),output(sum,"s"),output(star,"rows")},leaf);
    auto result=execute(con,normal.compile(con,"SELECT * FROM (VALUES (0::INTEGER,2::INTEGER),(1,2),(1,NULL)) t(k,v)"));
    check(result->RowCount()==1 && result->Collection().GetValue(0,0).GetValue<int64_t>()==2 &&
        result->Collection().GetValue(1,0).GetValue<int64_t>()==4 && result->Collection().GetValue(2,0).GetValue<int64_t>()==3,
        "permanent AggUtils two-phase requests compile to real native states/combine/finalize and result aliases");
    auto empty=execute(con,normal.compile(con,"SELECT NULL::INTEGER k,NULL::INTEGER v WHERE false"));
    check(empty->RowCount()==1 && empty->Collection().GetValue(0,0).GetValue<int64_t>()==0 && empty->Collection().GetValue(1,0).IsNull() &&
        empty->Collection().GetValue(2,0).GetValue<int64_t>()==0,"empty global phases derive native defaults without synthetic C++ rows");
    Plans complete_grouped;
    a::AggUtils(complete_grouped.backend, false).plan_aggregate_without_distinct({k},{count,sum,star},
        {k,output(count,"n"),output(sum,"s"),output(star,"rows")},leaf);
    check(complete_grouped.phases().size()==1 && complete_grouped.phases()[0].aggregate_expressions[0]->mode()==c::AggregateMode::Complete,
        "disabled state path emits one raw-input Complete request");
    auto complete_rows=execute(con,complete_grouped.compile(con,
        "SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,2),(1,NULL)) t(k,v)"));
    check(complete_rows->RowCount()==1 && complete_rows->Collection().GetValue(1,0).GetValue<int64_t>()==2 &&
        complete_rows->Collection().GetValue(2,0).GetValue<int64_t>()==4 && complete_rows->Collection().GetValue(3,0).GetValue<int64_t>()==3,
        "Complete preserves duplicate and NULL aggregate semantics without exported partial states");
    check(execute(con,complete_grouped.compile(con,"SELECT NULL::INTEGER k,NULL::INTEGER v WHERE false"))->RowCount()==0,
        "empty grouped Complete emits no rows");
    Plans grouped;grouped.planner().plan_aggregate_without_distinct({k},{sum},{k,output(sum,"s")},leaf);
    check(execute(con,grouped.compile(con,"SELECT NULL::INTEGER k,NULL::INTEGER v WHERE false"))->RowCount()==0,"empty grouped phases emit no rows");
    auto distinct=lemo::bind_native_count(con,v)->to_aggregate_expression(true);
    Plans four;four.planner().plan_aggregate_with_one_distinct({k},{distinct},{sum},{v},{v},{k,output(distinct,"d"),output(sum,"s")},leaf);
    auto distinct_result=execute(con,four.compile(con,"SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,2),(1,3),(1,NULL)) t(k,v)",
        lemo::NativeAggregateDistinctInput::PreparedByPlanner));
    check(distinct_result->RowCount()==1 && distinct_result->Collection().GetValue(1,0).GetValue<int64_t>()==2 &&
        distinct_result->Collection().GetValue(2,0).GetValue<int64_t>()==7,"four phases handle mixed PartialMerge/Partial, offsets, and original DISTINCT result identities");
    rejects([&]{four.compile(con,"SELECT 1::INTEGER k,2::INTEGER v");},"DISTINCT requires planner-prepared");
    Request complete;complete.child=leaf;complete.grouping_expressions={};complete.aggregate_expressions={count,sum};
    complete.aggregate_attributes={count->result_attribute(),sum->result_attribute()};complete.result_expressions={output(count,"n"),output(sum,"s")};
    auto complete_result=execute(con,lemo::compile_native_aggregate_phase(con,complete,input(con,"SELECT 1::INTEGER k,5::INTEGER v"),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},lemo::NativeAggregateDistinctInput::NoDistinct));
    check(complete_result->Collection().GetValue(1,0).GetValue<int64_t>()==5,"Complete evaluates raw native aggregate directly");
    Plans grouping_only;grouping_only.planner().plan_aggregate_without_distinct({k},{},{planning_node<c::Alias>(c::Literal::true_literal(),"constant")},leaf);
    auto keys=execute(con,grouping_only.compile(con,"SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,3),(2,4)) t(k,v)"));
    check(keys->RowCount()==2 && keys->Collection().GetValue(0,0).GetValue<bool>(),"grouping-only phases execute result projection");
    Request mixed_final=four.phases()[2];mixed_final.child=node(four.phases()[1]);
    mixed_final.aggregate_expressions={four.phases().back().aggregate_expressions[0],star};
    mixed_final.aggregate_attributes={sum->result_attribute(),star->result_attribute()};
    mixed_final.result_expressions={k,output(sum,"s"),output(star,"rows")};
    Plans first_two;first_two.assign({four.phases()[0],four.phases()[1]});
    auto final_complete=execute(con,lemo::compile_native_aggregate_phase(con,mixed_final,
        first_two.compile(con,"SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,2),(1,3),(1,NULL)) t(k,v)"),
        {d::TableIndex(1100),d::TableIndex(1101),d::TableIndex(1102),d::TableIndex(1103)},lemo::NativeAggregateDistinctInput::NoDistinct));
    check(final_complete->RowCount()==1 && final_complete->Collection().GetValue(1,0).GetValue<int64_t>()==7 &&
        final_complete->Collection().GetValue(2,0).GetValue<int64_t>()==3,"Final/Complete mix merges state while raw CountStar updates independently");
    Plans strategy_plans;
    auto strategy=planning_node<e::Aggregation>(strategy_plans.backend);
    auto logical=planning_node<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{
        k,planning_node<c::Alias>(sum,"sum"),planning_node<c::Alias>(count,"count")},
        planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k,v}));
    strategy->apply(logical);
    auto strategy_result=execute(con,strategy_plans.compile(con,"SELECT * FROM (VALUES (1::INTEGER,2::INTEGER),(1,3)) t(k,v)"));
    check(strategy_result->RowCount()==1 && strategy_result->Collection().GetValue(1,0).GetValue<int64_t>()==5 &&
        strategy_result->Collection().GetValue(2,0).GetValue<int64_t>()==2,"real LP extraction and Aggregation strategy feed native two-phase compilation");
    auto wrong=normal.phases().back();wrong.initial_input_buffer_offset=1;
    rejects([&]{auto child=lemo::compile_native_aggregate_phase(con,normal.phases()[0],input(con,"SELECT 1::INTEGER k,2::INTEGER v"),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},lemo::NativeAggregateDistinctInput::NoDistinct);
        lemo::compile_native_aggregate_phase(con,wrong,std::move(child),{d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},
            lemo::NativeAggregateDistinctInput::NoDistinct);},"state identity or buffer offset");
    auto foreign=normal.phases().back();
    foreign.aggregate_expressions[0]=planning_node<c::AggregateExpression>(star->aggregate_function(),c::AggregateMode::Final,false);
    rejects([&]{auto child=lemo::compile_native_aggregate_phase(con,normal.phases()[0],input(con,"SELECT 1::INTEGER k,2::INTEGER v"),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},lemo::NativeAggregateDistinctInput::NoDistinct);
        lemo::compile_native_aggregate_phase(con,foreign,std::move(child),{d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},
            lemo::NativeAggregateDistinctInput::NoDistinct);},"state identity or buffer offset");
    auto mixed=normal.phases().front();mixed.aggregate_expressions.push_back(normal.phases().back().aggregate_expressions[0]);
    rejects([&]{lemo::compile_native_aggregate_phase(con,mixed,input(con,"SELECT 1::INTEGER k,2::INTEGER v"),
        {d::TableIndex(1000),d::TableIndex(1001),d::TableIndex(1002),d::TableIndex(1003)},lemo::NativeAggregateDistinctInput::NoDistinct);},"cannot mix");
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();});std::cout<<"Native Spark aggregate phase compilation passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
