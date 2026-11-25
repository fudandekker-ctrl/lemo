#include "lemo/native_planning/fragment.hpp"
#include "lemo/native_planning/task.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include "../planning_fixture.hpp"
#include "../execution/managed_physical_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/spark_task/expand.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/optimizer/rewrite_distinct_aggregates.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;using lemo::test::planning_cast;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
class Input final:public e::LeafExecNode{
    using Output=c::FieldCodec<Attributes>::Stored;using Order=c::FieldCodec<c::SortOrder::Ordering>::Stored;
    struct GCArgs{GCBase base;std::tuple<Output,cppgc::Member<const c::Partitioning>,Order> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attributes output,c::PartitioningPtr partitioning,c::SortOrder::Ordering order={}){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attributes>::store(access,std::move(output)),access.member(partitioning),c::FieldCodec<c::SortOrder::Ordering>::store(access,std::move(order))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Output>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{auto access=c::CurrentAccess::get();return access.local(fields_.get<1>());}
    c::SortOrder::Ordering output_ordering()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Order>::read(access,fields_.get<2>());}
    std::string node_name()const override{return "NativeInputFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf has no children");return planning_node<Input>(output(),output_partitioning(),output_ordering());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf has no expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("fixture source is supplied as a native tree");}
private:c::PlanningFields<Output,cppgc::Member<const c::Partitioning>,Order> fields_;
};
class InputStrategy final:public e::SparkStrategy {
    struct GCArgs{std::tuple<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>> fields;};friend struct c::NodeFactory<InputStrategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::LogicalPlan::Ptr logical,e::SparkPlan::Ptr physical){return {{access.member(logical),access.member(physical)}};}
public:
    InputStrategy(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const c::LogicalPlan::Ptr &logical)const override{auto access=c::CurrentAccess::get();return logical==access.local(fields_.get<0>())?Candidates{access.local(fields_.get<1>())}:Candidates{};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>,cppgc::Member<const e::SparkPlan>> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,{})}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void configure(std::vector<StrategyPtr> values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values));}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Stored> fields_;
};
using Native=c::QualifiedNative<lemo::NativePlanningConnection>;
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<Native> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &,lemo::NativePlanningConnection owner){return {{c::qualify_native(std::move(owner))}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest request)const override{
        auto support=lemo::qualify_native_hash_aggregate(*fields_.get<0>().get().get(),request);
        return planning_node<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child,std::move(support));
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key)const override{return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture default");}
    bool hash_key_supported(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture hash");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused fixture ordering");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{throw std::logic_error("unused fixture hints");}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Native> fields_;
};
auto attribute(const char *name){return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto input(d::Connection &con,const std::string &sql){
    auto statements=con.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&]{d::Planner planner(*con.context);planner.CreatePlan(std::move(statements.at(0)));result=std::move(planner.plan);});return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;}
void expand_codec_contract(const e::SparkPlan::Ptr &leaf, const e::SparkPlan::Ptr &expand) {
    d::DuckDB database(nullptr);d::Connection sender(database);
    lemo::NativeFragmentSource source;
    source.port=1;source.identity="expand-input";source.names={"a","b"};
    source.types={d::LogicalType::INTEGER,d::LogicalType::INTEGER};
    lemo::register_native_fragment_source(sender,source);
    const auto build=[&] {
        uint64_t next=10000;
        lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
        lemo::NativeTaskInputBinding binding{leaf,[](d::Connection &connection,const lemo::NativeTaskIndexAllocator &) {
            return input(connection,"SELECT * FROM "+lemo::native_source_function(1)+"()");
        }};
        lemo::NativeLogicalPlan plan;
        plan.root=lemo::compile_native_task_region(sender,expand,{binding},options);
        plan.types=plan.root->types;
        for(const auto &attribute:expand->output())plan.names.emplace_back(attribute->name());
        return plan;
    };
    auto plan=build();
    rejects([&]{lemo::serialize_native_fragment(sender,plan);},"UNNEST requires");
    const auto fragment=lemo::serialize_native_expand_fragment(sender,plan);
    check(fragment.expand && fragment.partitioning &&
        fragment.partitioning->scope==lemo::NativePartitionScope::RowLocal && fragment.output_lineage.empty(),
        "Expand codec must prove an independent row-local capability without inherited values");
    d::DuckDB independent(nullptr);d::Connection receiver(independent);
    lemo::register_native_fragment_source(receiver,source);
    const std::string rows="SELECT * FROM (VALUES (1::INTEGER,10::INTEGER),(2,20),(NULL,30))t(a,b)";
    auto restored=execute(receiver,lemo::restore_native_fragment(receiver,fragment,{{source,rows}}));
    check(restored->RowCount()==6,"Expand codec changed native generated row cardinality across engines");
    int inactive_a=0,inactive_b=0;
    for(size_t i=0;i<restored->RowCount();++i) {
        const auto group=restored->Collection().GetValue(2,i).GetValue<int>();
        if(group==0){++inactive_b;check(restored->Collection().GetValue(1,i).IsNull(),"restored Expand lost NULL b");}
        else {++inactive_a;check(group==1 && restored->Collection().GetValue(0,i).IsNull(),"restored Expand lost NULL a/group");}
    }
    check(inactive_a==3 && inactive_b==3,"Expand codec lost a projection domain");
    auto empty=execute(receiver,lemo::restore_native_fragment(receiver,fragment,
        {{source,"SELECT NULL::INTEGER a,NULL::INTEGER b WHERE false"}}));
    check(empty->RowCount()==0,"Expand manufactured rows for an empty native input");
    auto downgraded=fragment;downgraded.expand=false;
    rejects([&]{lemo::restore_native_fragment(receiver,downgraded,{{source,rows}});},"UNNEST requires");
    auto malformed=build();
    malformed.root->expressions[0]=d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(1));
    rejects([&]{lemo::serialize_native_expand_fragment(sender,malformed);},"sealed output");
}
void run(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &con=*owner.get();auto a=attribute("a"),b=attribute("b");
    auto leaf=planning_node<Input>(e::SparkPlan::Attributes{a,b},planning_node<c::SinglePartition>());
    auto x=attribute("x"),y=attribute("y"),gid=attribute("gid");
    const auto null=[](){return planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));};
    auto expand=planning_node<e::ExpandExec>(e::ExpandExec::Projections{
        {a,null(),planning_node<c::Literal>(d::Value::INTEGER(0))},
        {null(),b,planning_node<c::Literal>(d::Value::INTEGER(1))}},e::SparkPlan::Attributes{x,y,gid},leaf);
    const std::string rows="SELECT * FROM (VALUES (1::INTEGER,10::INTEGER),(2,20),(NULL,30)) t(a,b)";
    expand_codec_contract(leaf,expand);
    auto result=execute(con,lemo::compile_native_expand(con,*expand,input(con,rows),d::TableIndex(1000),d::TableIndex(1001)));
    check(result->RowCount()==6 && expand->output_partitioning()->num_partitions()==0 && expand->output_ordering().empty(),
        "native Expand generates every projection per input and declares source unknown partitioning");
    int first=0,second=0;
    for(size_t row=0;row<result->RowCount();++row){const auto group=result->Collection().GetValue(2,row).GetValue<int>();
        if(group==0){++first;check(result->Collection().GetValue(1,row).IsNull(),"inactive distinct input is native NULL");}
        else {++second;check(group==1 && result->Collection().GetValue(0,row).IsNull(),"other inactive input is native NULL");}}
    check(first==3 && second==3 && expand->references().contains(*a) && expand->references().contains(*b) && !expand->references().contains(*x),
        "references exclude produced output attributes and both projection domains preserve multiplicity");
    check(expand->clone()->fast_equals(*expand),"Expand copy retains nested projection shape and output identities");
    auto empty=execute(con,lemo::compile_native_expand(con,*expand,input(con,"SELECT NULL::INTEGER a,NULL::INTEGER b WHERE false"),d::TableIndex(1000),d::TableIndex(1001)));
    check(empty->RowCount()==0,"empty input does not generate Expand rows");
    auto zero=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{},{},{}},e::SparkPlan::Attributes{},leaf);
    auto count=lemo::bind_native_count_star(con)->to_aggregate_expression();
    e::aggregate::AggregateExecRequest complete;complete.child=zero;complete.aggregate_expressions={count};complete.aggregate_attributes={count->result_attribute()};complete.result_expressions={count->result_attribute()};
    auto expanded=lemo::compile_native_expand(con,*zero,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));
    auto counted=execute(con,lemo::compile_native_aggregate_phase(con,complete,std::move(expanded),
        {d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},lemo::NativeAggregateDistinctInput::NoDistinct));
    check(counted->Collection().GetValue(0,0).GetValue<int64_t>()==9,"zero-column Expand preserves generated row bag for native CountStar");
    auto no_projections=planning_node<e::ExpandExec>(e::ExpandExec::Projections{},e::SparkPlan::Attributes{x},leaf);
    rejects([&]{lemo::compile_native_expand(con,*no_projections,input(con,rows),d::TableIndex(1000),d::TableIndex(1001));},"at least one projection");
    auto only_null=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{null()}},e::SparkPlan::Attributes{x},leaf);
    auto null_rows=execute(con,lemo::compile_native_expand(con,*only_null,input(con,rows),d::TableIndex(1000),d::TableIndex(1001)));
    check(null_rows->RowCount()==3 && null_rows->Collection().GetValue(0,0).IsNull(),"all-NULL projection still produces one row per input");
    auto string_attribute=planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));
    auto strings=planning_node<Input>(e::SparkPlan::Attributes{string_attribute},planning_node<c::SinglePartition>());
    auto callable=lemo::bind_native_grouping_callable(con,c::AnnotatedType(string_attribute->data_type()));
    check(bool(callable),"fixture collation requires a native prepared key");
    auto prepared=planning_node<c::Alias>(planning_node<c::ApplyFunctionExpression>(*callable,c::Expression::Children{string_attribute}),"prepared");
    auto keys=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{prepared,string_attribute},strings);
    auto key=prepared->to_attribute();
    auto good=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{key},{planning_node<c::Literal>(d::Value(key->data_type()))}},e::SparkPlan::Attributes{key},keys);
    e::aggregate::AggregateExecRequest qualification;qualification.grouping_expressions={key};qualification.child=good;
    check(lemo::qualify_native_hash_aggregate(con,qualification).supported,"Expand carries prepared key facts only when every output projection is prepared or NULL");
    auto mixed=planning_node<e::ExpandExec>(e::ExpandExec::Projections{{key},{string_attribute}},e::SparkPlan::Attributes{key},keys);
    qualification.child=mixed;
    rejects([&]{lemo::qualify_native_hash_aggregate(con,qualification);},"prepared grouping keys");
    const auto logical_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{a,b});
    auto filtered=planning_node<c::Filter>(planning_node<c::IsNotNull>(a),logical_input);
    auto alias=planning_node<c::Alias>(b,"value");
    auto projected=planning_node<c::Project>(c::Project::ProjectList{alias},filtered);
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(projected->output()));
    auto order=compiler.bind_order(planning_node<c::SortOrder>(alias->to_attribute(),c::SortDirection::descending()));
    auto logical_sort=planning_node<c::Sort>(c::SortOrder::Ordering{order},true,projected);
    auto planner=planning_node<Planner>();auto basic=planning_node<e::BasicOperators>();
    planner->configure({planning_node<InputStrategy>(logical_input,leaf),basic});
    auto physical=planner->plan(logical_sort).next();
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
    lemo::NativeTaskInputBinding binding{leaf,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){return input(connection,rows);}};
    auto planned=execute(con,lemo::compile_native_task_region(con,physical,{binding},options));
    check(planned->RowCount()==2 && planned->Collection().GetValue(0,0).GetValue<int>()==20,
        "source BasicOperators plans LP Sort/Project/Filter into an executable permanent region");
    rejects([&]{basic->apply(planning_node<c::Distinct>(logical_input));},"optimizer lowering");
    c::RewriteDistinctAggregateBindings bindings;
    auto access=c::CurrentAccess::get();auto native=c::qualify_native(owner);
    bindings.max=decltype(bindings.max)::make(access,native,[](e::PlanningOwnerAccess &,const Native &connection,const c::Expression::Ptr &child)->c::RewriteDistinctAggregateBindings::Function{return lemo::bind_native_max(*connection.get().get(),child);});
    bindings.first=decltype(bindings.first)::make(access,native,[](e::PlanningOwnerAccess &,const Native &connection,const c::Expression::Ptr &child,bool ignore)->c::RewriteDistinctAggregateBindings::Function{return lemo::bind_native_first(*connection.get().get(),child,ignore);});
    using Equality=std::tuple<Native,c::LogicalPlan::Attributes>;
    bindings.equality=decltype(bindings.equality)::make(access,Equality{native,logical_input->output()},[](e::PlanningOwnerAccess &,const Equality &values,const c::Expression::Ptr &left,const c::Expression::Ptr &right)->e::PlanningBorrow<const c::EqualTo>{lemo::CatalystExpressionCompiler equality(*std::get<0>(values).get().get(),c::AttributeSeq(std::get<1>(values)));return planning_cast<const c::EqualTo>(equality.bind_equality(planning_node<c::EqualTo>(left,right)));});
    auto da=lemo::bind_native_count(con,a)->to_aggregate_expression(true), distinct_b=lemo::bind_native_sum(con,b)->to_aggregate_expression(true);
    auto aggregate=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{
        planning_node<c::Alias>(da,"da"),planning_node<c::Alias>(distinct_b,"db"),planning_node<c::Alias>(count,"n")},logical_input);
    auto rewritten=planning_node<c::RewriteDistinctAggregates>(bindings)->apply(aggregate);
    auto aggregation=planning_node<e::Aggregation>(planning_node<Backend>(owner));
    planner->configure({aggregation,planning_node<InputStrategy>(logical_input,leaf),basic});
    auto distinct_physical=planner->plan(rewritten).next();
    auto expanded_node=distinct_physical->find([](const e::SparkPlan::Ptr &node){return dynamic_cast<const e::ExpandExec *>(&*node)!=nullptr;});
    check(bool(expanded_node),"real DISTINCT rewrite reaches BasicOperators ExpandExec through SparkPlanner");
    auto expanded_rows=execute(con,lemo::compile_native_task_region(con,expanded_node,{binding},options));
    check(expanded_rows->RowCount()==9,"native Expand executes all real multiple-DISTINCT projection domains");
    rejects([&]{lemo::compile_native_task_region(con,distinct_physical,{binding},options);},"unmet physical");
    e::exchange::EnsureRequirementsOptions preparation;
    preparation.num_shuffle_partitions=7;preparation.default_num_shuffle_partitions=7;
    auto distinct_prepared=planning_node<e::exchange::EnsureRequirements>(true,e::exchange::EnsureRequirements::DistributionPtr{},preparation)->apply(distinct_physical);
    check(e::exchange::ValidateRequirements::validate(*distinct_prepared),"real multi-DISTINCT physical tree has distinct_prepared distribution and ordering");
    size_t keyed_shuffles=0,necessary_single=0;
    distinct_prepared->foreach([&](const e::SparkPlan::Ptr &node){
        if(auto shuffle=planning_cast<const e::exchange::ShuffleExchangeExec>(node)){
            if(dynamic_cast<const c::SinglePartition *>(&*shuffle->output_partitioning()))++necessary_single;
            else {++keyed_shuffles;check(shuffle->output_partitioning()->num_partitions()==7,"keyed DISTINCT shuffle retains configured parallelism");}
        }
    });
    check(keyed_shuffles>0 && necessary_single==1,"multi-DISTINCT uses keyed parallel shuffle and only final global aggregate gathers");
    rejects([&]{lemo::compile_native_task_region(con,distinct_prepared,{binding},options);},"Unsupported physical node Exchange");

}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();});std::cout<<"Native Expand and BasicOperators passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
