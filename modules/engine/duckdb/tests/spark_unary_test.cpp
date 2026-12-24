#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/execution/remove_redundant_projects.hpp"
#include "lemo/execution/remove_redundant_sorts.hpp"
#include "lemo/execution/replace_hash_with_sort_agg.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/spark_task/region.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <map>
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
    std::string arg_string(int32_t)const override{return {};}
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
    using Nodes=std::vector<cppgc::Member<const e::aggregate::HashAggregateExec>>;
    struct GCArgs{std::tuple<Native,bool,Nodes> fields;};friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &,lemo::NativePlanningConnection owner,bool hash){return {{c::qualify_native(std::move(owner)),hash,Nodes{}}};}
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest request)const override{
        if(!fields_.get<1>())return planning_node<e::aggregate::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child);
        auto support=lemo::qualify_native_hash_aggregate(*fields_.get<0>().get().get(),request);
        auto node=planning_node<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,request.initial_input_buffer_offset,request.result_expressions,request.child,std::move(support));
        fields_.get<2>().push_back(c::CurrentAccess::get().member(node));return node;
    }
    auto nodes()const{return member_view(fields_.get<2>());}
    e::aggregate::AggregateExecRequest last_request()const{
        auto node=nodes()[nodes().size()-1];
        return {node->required_child_distribution_expressions(),node->is_streaming(),node->num_shuffle_partitions(),node->grouping_expressions(),node->aggregate_expressions(),node->aggregate_attributes(),node->initial_input_buffer_offset(),node->result_expressions(),node->child()};
    }
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key)const override{return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture default");}
    bool hash_key_supported(const c::Expression::Ptr &)const override{throw std::logic_error("unused fixture hash");}
    bool orderable_keys(const c::Expression::Children &)const override{throw std::logic_error("unused fixture ordering");}
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{throw std::logic_error("unused fixture hints");}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<Native,bool,Nodes> fields_;
};
auto attribute(const char *name){return planning_node<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto input(d::Connection &con,const std::string &sql){
    auto statements=con.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&]{d::Planner planner(*con.context);planner.CreatePlan(std::move(statements.at(0)));result=std::move(planner.plan);});return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;}
void run(){
    d::DuckDB db(nullptr);auto owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(db));auto &con=*owner.get();auto k=attribute("k"),v=attribute("v");
    auto ordered=planning_node<c::SortOrder>(v,c::SortDirection::ascending());
    auto source=planning_node<Input>(e::SparkPlan::Attributes{k,v},planning_node<c::HashPartitioning>(c::Expression::Children{v},3),c::SortOrder::Ordering{ordered});
    auto renamed=planning_node<c::Alias>(v,"renamed");
    auto project=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{renamed,k},source);
    auto projected_hash=planning_cast<const c::HashPartitioning>(project->output_partitioning());
    check(projected_hash && projected_hash->children()[0]->semantic_equals(*renamed->to_attribute()) &&
        project->output_ordering().size()==1 && project->output_ordering()[0]->child()->semantic_equals(*renamed->to_attribute()),
        "Project aliases propagate both native-independent hash and ordering properties");
    auto drop=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{k},source);
    check(planning_cast<const c::UnknownPartitioning>(drop->output_partitioning()) &&
        drop->output_partitioning()->num_partitions()==3 && drop->output_ordering().empty(),"dropping key forgets guarantees without collapsing partition count");
    auto non_null=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(v),source);
    check(!non_null->output()[1]->nullable() && non_null->output()[1]->expr_id()==v->expr_id() &&
        non_null->output_partitioning()==source->output_partitioning() && non_null->output_ordering()==source->output_ordering(),
        "Filter preserves identities/properties while refining direct IsNotNull output");
    auto tolerant=planning_node<c::Coalesce>(c::Expression::Children{v,planning_node<c::Literal>(d::Value::INTEGER(1))});
    auto tolerant_filter=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(tolerant),source);
    check(tolerant_filter->output()[1]->nullable(),"null-tolerant chain does not make every reference non-NULL");
    lemo::CatalystExpressionCompiler type_compiler(con,c::AttributeSeq(source->output()));
    auto tolerant_cast=type_compiler.bind_cast(planning_node<c::Cast>(tolerant,d::LogicalType::BIGINT));
    auto nested_tolerant_filter=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(tolerant_cast),source);
    check(nested_tolerant_filter->output()[1]->nullable(),"null-intolerant root above a tolerant child cannot refine its references");
    auto strict_cast=type_compiler.bind_cast(planning_node<c::Cast>(v,d::LogicalType::BIGINT));
    auto strict_filter=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(strict_cast),source);
    check(!strict_filter->output()[1]->nullable(),"fully null-intolerant chain refines referenced attribute");
    auto disjunction=planning_node<e::FilterExec>(planning_node<c::Or>(planning_node<c::IsNotNull>(v),c::Literal::true_literal()),source);
    check(disjunction->output()[1]->nullable(),"IsNotNull inside OR is not a guaranteed top-level conjunct");
    auto filter=planning_node<e::FilterExec>(planning_node<c::IsNotNull>(renamed->to_attribute()),project);
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(filter->output()));
    auto order=compiler.bind_order(planning_node<c::SortOrder>(filter->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    auto sort=planning_node<e::SortExec>(c::SortOrder::Ordering{order},false,filter);
    const std::string rows="SELECT * FROM (VALUES (0::INTEGER,2::INTEGER),(1,NULL),(2,9),(3,3)) t(k,v)";
    auto tree=lemo::compile_native_project(con,*project,input(con,rows),d::TableIndex(1000));
    tree=lemo::compile_native_filter(con,*filter,std::move(tree));tree=lemo::compile_native_sort(con,*sort,std::move(tree));
    check(tree->type==d::LogicalOperatorType::LOGICAL_ORDER_BY && tree->children[0]->type==d::LogicalOperatorType::LOGICAL_FILTER &&
        tree->children[0]->children[0]->type==d::LogicalOperatorType::LOGICAL_PROJECTION,"ordinary operators form one continuous native tree");
    auto result=execute(con,std::move(tree));check(result->RowCount()==3 && result->Collection().GetValue(0,0).GetValue<int>()==9 &&
        result->Collection().GetValue(0,1).GetValue<int>()==3 && result->Collection().GetValue(0,2).GetValue<int>()==2,
        "DuckDB computes aliases, filters NULL and sorts the complete local pipeline");
    auto null_filter=planning_node<e::FilterExec>(planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN)),source);
    check(execute(con,lemo::compile_native_filter(con,*null_filter,input(con,rows)))->RowCount()==0,"NULL predicate rejects rows in native Filter");
    auto global=planning_node<e::SortExec>(c::SortOrder::Ordering{ordered},true,source);
    check(planning_cast<const c::OrderedDistribution>(global->required_child_distribution()[0]) &&
        planning_cast<const c::UnspecifiedDistribution>(sort->required_child_distribution()[0]),"Sort separates global distribution requirement from local ordering");
    rejects([&]{lemo::compile_native_sort(con,*global,input(con,rows));},"child distribution");
    auto single=planning_node<Input>(e::SparkPlan::Attributes{k,v},planning_node<c::SinglePartition>());
    lemo::CatalystExpressionCompiler key_compiler(con,c::AttributeSeq(single->output()));
    for(bool descending:{false,true})for(bool first:{false,true}){
        auto key=key_compiler.bind_order(planning_node<c::SortOrder>(v,descending?c::SortDirection::descending():c::SortDirection::ascending(),
            first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
        auto sorted=planning_node<e::SortExec>(c::SortOrder::Ordering{key},true,single);
        auto ordered_rows=execute(con,lemo::compile_native_sort(con,*sorted,input(con,rows)));
        check(ordered_rows->RowCount()==4 && ordered_rows->Collection().GetValue(1,first?0:3).IsNull(),
            "native Sort retains explicit NULL placement for both directions");
        check(ordered_rows->Collection().GetValue(1,first?1:0).GetValue<int>()==(descending?9:2),
            "global Sort with already satisfied distribution performs the specified local order");
    }
    auto false_filter=planning_node<e::FilterExec>(c::Literal::false_literal(),source);
    check(execute(con,lemo::compile_native_filter(con,*false_filter,input(con,rows)))->RowCount()==0,"FALSE predicate rejects rows in native Filter");
    auto forced=planning_node<e::SortExec>(c::SortOrder::Ordering{order},false,filter,1);
    rejects([&]{auto child=lemo::compile_native_project(con,*project,input(con,rows),d::TableIndex(1000));child=lemo::compile_native_filter(con,*filter,std::move(child));lemo::compile_native_sort(con,*forced,std::move(child));},"forced-spill");
    auto empty_project=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{},source);
    auto star=lemo::bind_native_count_star(con)->to_aggregate_expression();
    e::aggregate::AggregateExecRequest count;count.child=empty_project;count.aggregate_expressions={star};count.aggregate_attributes={star->result_attribute()};
    count.result_expressions={star->result_attribute()};
    auto empty_columns=lemo::compile_native_project(con,*empty_project,input(con,rows),d::TableIndex(1000));
    check(empty_columns->types.empty(),"zero-column Project keeps a zero-column native schema");
    auto counted=execute(con,lemo::compile_native_aggregate_phase(con,count,std::move(empty_columns),
        {d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},lemo::NativeAggregateDistinctInput::NoDistinct));
    check(counted->Collection().GetValue(0,0).GetValue<int64_t>()==4,"zero-column Project preserves row multiplicity for downstream CountStar");
    uint64_t next_index=1000;
    lemo::NativeTaskRegionOptions region_options;
    region_options.allocate_index=[&]{return d::TableIndex(next_index++);};
    int input_calls=0;
    const lemo::NativeTaskInputBinding binding{source,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){++input_calls;return input(connection,rows+" ORDER BY v ASC NULLS FIRST");}};
    auto region=lemo::compile_native_task_region(con,sort,{binding},region_options);
    check(input_calls==1 && region->type==d::LogicalOperatorType::LOGICAL_PROJECTION && region->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"Task region compiles continuous physical tree with one explicit input occurrence");
    check(execute(con,std::move(region))->RowCount()==3,"compiled Task region executes the whole local pipeline");
    // A long IN remains a native expression in one Task region; DuckDB may
    // optimize it into its own local MARK join. No framework boundary is added.
    lemo::CatalystExpressionCompiler in_compiler(con,c::AttributeSeq(source->output()));
    c::Expression::Children candidates{planning_node<c::Literal>(d::Value::INTEGER(2)),
        planning_node<c::Literal>(d::Value::INTEGER(9)),planning_node<c::Literal>(d::Value::INTEGER(2)),
        planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER))};
    for(int candidate=20;candidate<40;++candidate)candidates.push_back(planning_node<c::Literal>(d::Value::INTEGER(candidate)));
    auto membership=in_compiler.bind_in(planning_node<c::In>(v,std::move(candidates)));
    auto member=planning_node<c::Alias>(membership,"member");
    auto member_project=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{k,member},source);
    auto member_filter=planning_node<e::FilterExec>(member->to_attribute(),member_project);
    const auto membership_calls_before=input_calls;
    auto member_tree=lemo::compile_native_task_region(con,member_filter,{binding},region_options);
    check(input_calls==membership_calls_before+1 && member_tree->type==d::LogicalOperatorType::LOGICAL_PROJECTION &&
        member_tree->children[0]->type==d::LogicalOperatorType::LOGICAL_FILTER &&
        member_tree->children[0]->children[0]->type==d::LogicalOperatorType::LOGICAL_PROJECTION,
        "IN Project and Filter compile in one continuous Task tree with one source occurrence");
    auto members=execute(con,std::move(member_tree));
    std::vector<int> member_keys;
    for(d::idx_t row=0;row<members->RowCount();++row){
        member_keys.push_back(members->Collection().GetValue(0,row).GetValue<int>());
        check(members->Collection().GetValue(1,row).GetValue<bool>(),"membership Filter keeps only TRUE");
    }
    std::sort(member_keys.begin(),member_keys.end());
    check(member_keys==std::vector<int>({0,2}),"complete native Task retains exact IN matches, duplicates and NULL semantics through local optimization");
    {
        std::vector<d::Value> raw_values{d::Value::INTEGER(2),d::Value::INTEGER(9),d::Value::INTEGER(2),d::Value(d::LogicalType::INTEGER)};
        for(int candidate=20;candidate<40;++candidate)raw_values.push_back(d::Value::INTEGER(candidate));
        auto set_membership=in_compiler.bind_in_set(planning_node<c::InSet>(v,c::LiteralValueSet(std::move(raw_values))));
        const auto raw_hash=set_membership->hset().hash_code();
        auto set_member=planning_node<c::Alias>(set_membership,"set_member");
        auto set_project=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{k,set_member},source);
        auto set_filter=planning_node<e::FilterExec>(set_member->to_attribute(),set_project);
        const auto before_input_calls=input_calls;
        auto set_tree=lemo::compile_native_task_region(con,set_filter,{binding},region_options);
        check(input_calls==before_input_calls+1 && set_tree->type==d::LogicalOperatorType::LOGICAL_PROJECTION &&
            set_tree->children[0]->type==d::LogicalOperatorType::LOGICAL_FILTER &&
            set_tree->children[0]->children[0]->type==d::LogicalOperatorType::LOGICAL_PROJECTION,
            "InSet Project and Filter compile in one continuous native Task with one source occurrence");
        auto set_rows=execute(con,std::move(set_tree));
        std::vector<int> set_keys;
        for(d::idx_t row=0;row<set_rows->RowCount();++row){
            set_keys.push_back(set_rows->Collection().GetValue(0,row).GetValue<int>());
            check(set_rows->Collection().GetValue(1,row).GetValue<bool>(),"InSet Filter keeps only TRUE");
        }
        std::sort(set_keys.begin(),set_keys.end());
        check(set_keys==std::vector<int>({0,2}),"complete native Task preserves exact InSet membership with duplicates and NULL");
        check(set_membership->hset().size()==23 && set_membership->hset().hash_code()==raw_hash,
            "Task lowering and local optimization do not replace the raw statistics set");
    }
    rejects([&]{lemo::compile_native_task_region(con,sort,{},region_options);},"Unsupported physical node");
    auto wrong_binding=binding;wrong_binding.boundary=source->clone();
    rejects([&]{lemo::compile_native_task_region(con,sort,{wrong_binding},region_options);},"Unsupported physical node");
    const auto calls_before=input_calls;
    rejects([&]{lemo::compile_native_task_region(con,global,{binding},region_options);},"unmet physical");
    check(input_calls==calls_before,"unprepared global sort fails before constructing native input");
    auto collision=region_options;collision.allocate_index=[] {return d::TableIndex(0);};
    rejects([&]{lemo::compile_native_task_region(con,project,{binding},collision);},"colliding index");
    rejects([&]{lemo::compile_native_task_region(con,sort,{binding,binding},region_options);},"Duplicate physical identity");
    rejects([&]{lemo::compile_native_task_region(con,sort,{binding,wrong_binding},region_options);},"unused input boundary");
    auto pass_through=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{k,v},source);
    auto allocating_binding=binding;
    allocating_binding.build=[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &allocate){
        return lemo::compile_native_project(connection,*pass_through,input(connection,rows+" ORDER BY v ASC NULLS FIRST"),allocate());
    };
    check(execute(con,lemo::compile_native_task_region(con,sort,{allocating_binding},region_options))->RowCount()==3,
        "input provider and region share the allocator while preserving native binder index reservations");
    auto deferred=planning_node<e::PlanLater>(planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k,v}));
    rejects([&]{lemo::compile_native_task_region(con,deferred,{},region_options);},"PlanLater");
    rejects([&]{auto unresolved=binding;unresolved.boundary=deferred;lemo::compile_native_task_region(con,deferred,{unresolved},region_options);},"PlanLater");
    // A contrived outside producer has unmet requirements. The binding stands
    // for a separately supplied materialized input, never producer replay.
    auto consumer=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{k,v},global);
    check(!e::exchange::ValidateRequirements::validate(*consumer),"outside producer requirement is deliberately unmet in boundary fixture");
    auto materialized=binding;materialized.boundary=global;
    check(execute(con,lemo::compile_native_task_region(con,consumer,{materialized},region_options))->RowCount()==4,
        "Task input boundary stops recursion into outside producer requirements");
    const auto group_order=planning_node<c::SortOrder>(k,c::SortDirection::ascending());
    auto sorted_source=planning_node<Input>(e::SparkPlan::Attributes{k,v},planning_node<c::SinglePartition>(),c::SortOrder::Ordering{group_order});
    const auto logical_source=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{k,v});
    const auto sum=lemo::bind_native_sum(con,v)->to_aggregate_expression();
    const auto logical_group=planning_node<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k,planning_node<c::Alias>(sum,"total")},logical_source);
    auto planner=planning_node<Planner>();
    auto aggregation=planning_node<e::Aggregation>(planning_node<Backend>(owner,false));
    planner->configure({aggregation,planning_node<InputStrategy>(logical_source,sorted_source)});
    auto physical=planner->plan(logical_group).next();
    const std::string grouped_rows="SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(0,4),(2,3),(1,9)) t(k,v) ORDER BY k ASC NULLS FIRST";
    lemo::NativeTaskInputBinding grouped_input{sorted_source,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){return input(connection,grouped_rows);}};
    auto group_region=lemo::compile_native_task_region(con,physical,{grouped_input},region_options);
    check(group_region->type==d::LogicalOperatorType::LOGICAL_PROJECTION && group_region->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"SortAggregate declared output order is realized by native order after aggregate");
    auto grouped_result=execute(con,std::move(group_region));
    check(grouped_result->RowCount()==3 && grouped_result->Collection().GetValue(0,0).GetValue<int>()==0 &&
        grouped_result->Collection().GetValue(0,1).GetValue<int>()==1 && grouped_result->Collection().GetValue(0,2).GetValue<int>()==2 &&
        grouped_result->Collection().GetValue(1,2).GetValue<int64_t>()==5,
        "real LP to SparkPlanner and prepared physical region produces ordered native grouped results");
    auto hash_source=planning_node<Input>(e::SparkPlan::Attributes{k,v},planning_node<c::SinglePartition>());
    auto hash_backend=planning_node<Backend>(owner,true);
    const auto make_hash=[&](e::aggregate::AggregateExecRequest request,e::aggregate::HashAggregateSupport support){
        return planning_node<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,
            request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,
            request.initial_input_buffer_offset,request.result_expressions,request.child,std::move(support));
    };
    auto hash_strategy=planning_node<e::Aggregation>(hash_backend);
    auto hash_planner=planning_node<Planner>();hash_planner->configure({hash_strategy,planning_node<InputStrategy>(logical_source,hash_source)});
    auto hash_physical=hash_planner->plan(logical_group).next();
    check(hash_backend->nodes().size()==2 && hash_physical->output_ordering().empty() && hash_physical->required_child_ordering()[0].empty(),
        "qualified HashAggregate does not request or promise SortAggregate ordering");
    lemo::NativeTaskInputBinding hash_input{hash_source,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){
        return input(connection,"SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(0,4),(2,3),(1,9)) t(k,v)");}};
    check(e::exchange::ValidateRequirements::validate(*hash_physical),"resolved Hash physical tree satisfies source requirements");
    auto hash_region=lemo::compile_native_task_region(con,hash_physical,{hash_input},region_options);
    std::function<bool(const d::LogicalOperator &)> has_order;
    has_order=[&](const d::LogicalOperator &node){if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)return true;for(const auto &child:node.children)if(has_order(*child))return true;return false;};
    check(!has_order(*hash_region),"Hash region adds no input or output Sort");
    auto hash_result=execute(con,std::move(hash_region));std::map<int,int64_t> sums;
    for(size_t row=0;row<hash_result->RowCount();++row)sums[hash_result->Collection().GetValue(0,row).GetValue<int>()]=hash_result->Collection().GetValue(1,row).GetValue<int64_t>();
    check(sums==std::map<int,int64_t>{{0,4},{1,9},{2,5}},"real LP and Hash physical phases execute grouped native states without sorting");
    // Original physical preparation order, compared with optional rules off.
    auto ordered_hash_planner=planning_node<Planner>();
    auto ordered_hash_strategy=planning_node<e::Aggregation>(planning_node<Backend>(owner,true));
    ordered_hash_planner->configure({ordered_hash_strategy,planning_node<InputStrategy>(logical_source,sorted_source)});
    auto ordered_hash=ordered_hash_planner->plan(logical_group).next();
    auto identity_project=planning_node<e::ProjectExec>(e::ProjectExec::NamedList{ordered_hash->output()[0],ordered_hash->output()[1]},ordered_hash);
    identity_project->set_logical_link(logical_group);
    auto outer_sort=planning_node<e::SortExec>(c::SortOrder::Ordering{planning_node<c::SortOrder>(k,c::SortDirection::ascending())},false,identity_project);
    const auto prepare=[&](bool enabled){return e::QueryExecution::prepare_for_execution({
        planning_node<e::RemoveRedundantProjects>(enabled),planning_node<e::exchange::EnsureRequirements>(),
        planning_node<e::ReplaceHashWithSortAgg>(enabled),planning_node<e::RemoveRedundantSorts>(enabled)},outer_sort);};
    auto enabled=prepare(true),disabled=prepare(false);
    const auto fused=planning_cast<const e::aggregate::SortAggregateExec>(enabled);
    check(fused && fused->child()==sorted_source && fused->aggregate_expressions()[0]->mode()==c::AggregateMode::Complete,
        "physical preparations fuse matching ordered native Partial/Final into Complete and remove redundant Project/Sort");
    const auto filtered_count=planning_node<c::AggregateExpression>(lemo::bind_native_count(con,v),
        c::AggregateMode::Complete,false,planning_node<c::IsNull>(k));
    const auto unfiltered_count=lemo::bind_native_count_star(con)->to_aggregate_expression();
    const auto filtered_logical=planning_node<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{
        k,planning_node<c::Alias>(filtered_count,"filtered_count"),planning_node<c::Alias>(unfiltered_count,"all_count")},logical_source);
    const auto filtered_physical=ordered_hash_planner->plan(filtered_logical).next();
    const std::string filtered_rows="SELECT * FROM (VALUES (NULL::INTEGER,5::INTEGER),(1,9),(1,NULL),(2,3),(2,2),(NULL,NULL)) t(k,v)";
    lemo::NativeTaskInputBinding filtered_input{sorted_source,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){
        return input(connection,filtered_rows+" ORDER BY k ASC NULLS FIRST");}};
    const auto bag=[](const auto &result) {
        std::vector<std::vector<std::string>> rows;
        for(d::idx_t row=0;row<result->RowCount();++row) {
            std::vector<std::string> values;
            for(d::idx_t column=0;column<3;++column)values.push_back(result->Collection().GetValue(column,row).ToString());
            rows.push_back(std::move(values));
        }
        std::sort(rows.begin(),rows.end());return rows;
    };
    const auto filtered_oracle=con.Query("SELECT k,count(v) FILTER(WHERE k IS NULL),count(*) FROM ("+filtered_rows+") t GROUP BY k");
    if(filtered_oracle->HasError())filtered_oracle->ThrowError();
    for(const bool replace:{false,true}) {
        const auto prepared=e::QueryExecution::prepare_for_execution({planning_node<e::exchange::EnsureRequirements>(),
            planning_node<e::ReplaceHashWithSortAgg>(replace),planning_node<e::RemoveRedundantSorts>()},filtered_physical);
        if(replace) {
            const auto complete=planning_cast<const e::aggregate::SortAggregateExec>(prepared);
            check(complete && complete->child()==sorted_source && complete->aggregate_expressions()[0]->filter().has_value() &&
                !complete->aggregate_expressions()[1]->filter(),"Complete fusion restores only the actual filtered Partial update predicate");
        }
        const auto result=execute(con,lemo::compile_native_task_region(con,prepared,{filtered_input},region_options));
        check(bag(result)==bag(filtered_oracle),"enabled and disabled Complete fusion preserve FILTER, NULLs, duplicates and unfiltered aggregates");
    }
    check(e::exchange::ValidateRequirements::validate(*enabled) && e::exchange::ValidateRequirements::validate(*disabled),
        "enabled and disabled optional preparations retain valid distribution and ordering");
    lemo::NativeTaskInputBinding ordered_binding{sorted_source,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){
        return input(connection,"SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(NULL,5),(0,4),(2,3),(1,9)) t(k,v) ORDER BY k NULLS FIRST");}};
    auto enabled_result=execute(con,lemo::compile_native_task_region(con,enabled,{ordered_binding},region_options));
    auto disabled_result=execute(con,lemo::compile_native_task_region(con,disabled,{ordered_binding},region_options));
    check(enabled_result->RowCount()==4 && enabled_result->Collection().GetValue(0,0).IsNull() &&
        enabled_result->Collection().GetValue(1,0).GetValue<int64_t>()==5 &&
        enabled_result->Collection().GetValue(0,1).GetValue<int>()==0 &&
        enabled_result->Collection().GetValue(0,3).GetValue<int>()==2 &&
        enabled_result->Collection().GetValue(1,3).GetValue<int64_t>()==5,"native prepared aggregate retains NULL/duplicate groups and required output ordering");
    check(disabled_result->RowCount()==enabled_result->RowCount(),"optional preparation result cardinality matches baseline");
    for(size_t row=0;row<enabled_result->RowCount();++row)for(size_t column=0;column<2;++column)
        check(d::Value::NotDistinctFrom(enabled_result->Collection().GetValue(column,row),disabled_result->Collection().GetValue(column,row)),
            "optional physical rules preserve exact ordered native results");
    const auto hash=planning_cast<const e::aggregate::HashAggregateExec>(hash_physical);
    auto resolved_hash_request=hash_backend->last_request();resolved_hash_request.child=hash->child();
    check(hash->clone()->fast_equals(*hash) && hash->all_attributes().size()==hash->child()->output().size()+3,
        "Hash copies preserve frozen qualification and source allAttributes layout");
    check(hash->same_result(*hash->clone()),"Hash inherited canonicalization uses complete source attributes");
    check(hash->to_sort_aggregate()->required_child_ordering()[0].size()==1,"source Hash-to-Sort metadata conversion retains aggregate constructor fields");
    auto invalid_support=hash->native_support();invalid_support.supported=false;
    rejects([&]{make_hash(resolved_hash_request,invalid_support);},"qualified native");
    auto stale_support=hash->native_support();stale_support.engine_build+="-changed";
    auto stale_hash=make_hash(resolved_hash_request,stale_support);
    rejects([&]{lemo::compile_native_task_region(con,stale_hash,{hash_input},region_options);},"qualification changed");
    auto changed_environment = hash->native_support();
    check(!changed_environment.binding_environment.empty(), "Hash aggregate requires its binding environment");
    changed_environment.binding_environment.clear();
    auto stale_environment = make_hash(resolved_hash_request, changed_environment);
    check(!hash->fast_equals(*stale_environment), "Hash aggregate identity must include the binding environment");
    rejects([&]{lemo::compile_native_task_region(con,stale_environment,{hash_input},region_options);},"qualification changed");
    auto cast_key=planning_node<c::AttributeReference>("different_type",d::LogicalType::BIGINT);
    rejects([&]{hash->transform_expressions_down([&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr>{
        if(const auto *attribute=dynamic_cast<const c::Attribute *>(&*expression);attribute && attribute->expr_id()==k->expr_id())return cast_key;
        return {};});},"qualified native");
    auto partitioned_source=planning_node<Input>(e::SparkPlan::Attributes{k,v},planning_node<c::HashPartitioning>(c::Expression::Children{k},3));
    auto key_alias=planning_node<c::Alias>(k,"key_alias");
    e::aggregate::AggUtils alias_hash_planner(planning_node<Backend>(owner,true));
    auto alias_hash=alias_hash_planner.plan_aggregate_without_distinct({k},{sum},{key_alias,planning_node<c::Alias>(sum->result_attribute(),"total")},partitioned_source)[0];
    auto alias_partition=planning_cast<const c::HashPartitioning>(alias_hash->output_partitioning());
    check(alias_partition && alias_partition->num_partitions()==3 && alias_partition->children()[0]->semantic_equals(*key_alias->to_attribute()),
        "Hash final result aliases preserve declared partition keys without changing parallelism");
    auto collated_key=planning_node<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));
    auto collated_input=planning_node<Input>(e::SparkPlan::Attributes{collated_key,v},planning_node<c::SinglePartition>());
    e::aggregate::AggregateExecRequest unprepared_group;unprepared_group.grouping_expressions={collated_key};unprepared_group.child=collated_input;
    rejects([&]{lemo::qualify_native_hash_aggregate(con,unprepared_group);},"prepared grouping keys");
    auto collated_logical_input=planning_node<c::LocalRelation>(c::LogicalPlan::Attributes{collated_key,v});
    auto collated_count=lemo::bind_native_count_star(con)->to_aggregate_expression();
    auto collated_aggregate=planning_node<c::Aggregate>(c::Expression::Children{collated_key},c::Aggregate::AggregateList{
        collated_key,planning_node<c::Alias>(collated_count,"n")},collated_logical_input);
    auto prepared_collation=lemo::prepare_native_aggregate_grouping(con,collated_aggregate);
    auto collated_planner=planning_node<Planner>();collated_planner->configure({hash_strategy,
        planning_node<InputStrategy>(collated_logical_input,collated_input)});
    auto collated_physical=collated_planner->plan(prepared_collation).next();
    auto settings=con.Query("SET threads=1");check(!settings->HasError(),"representative ordering fixture fixes native threads");
    lemo::NativeTaskInputBinding collated_binding{collated_input,[&](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){
        return input(connection,"SELECT s COLLATE nocase AS s,0::INTEGER AS v FROM (VALUES ('Z'::VARCHAR),('z')) t(s)");
    }};
    auto collated_result=execute(con,lemo::compile_native_task_region(con,collated_physical,{collated_binding},region_options));
    check(collated_result->RowCount()==1 && collated_result->Collection().GetValue(0,0).GetValue<std::string>()=="Z" &&
        collated_result->Collection().GetValue(1,0).GetValue<int64_t>()==2,
        "prepared collation keys and representative outputs execute through Hash LP, planner and native region");
    auto empty_hash_input=hash_input;
    empty_hash_input.build=[](d::Connection &connection,const lemo::NativeTaskIndexAllocator &){return input(connection,"SELECT NULL::INTEGER k,NULL::INTEGER v WHERE false");};
    check(execute(con,lemo::compile_native_task_region(con,hash_physical,{empty_hash_input},region_options))->RowCount()==0,
        "Hash grouped empty input emits no rows through the complete native region");
    auto global_count_logical=planning_node<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{
        planning_node<c::Alias>(collated_count,"count")},logical_source);
    auto global_count_physical=hash_planner->plan(global_count_logical).next();
    auto global_count_result=execute(con,lemo::compile_native_task_region(con,global_count_physical,{empty_hash_input},region_options));
    check(global_count_result->RowCount()==1 && global_count_result->Collection().GetValue(0,0).GetValue<int64_t>()==0,
        "Hash global empty input uses native aggregate initialization and finalization");
    check(project->clone()->fast_equals(*project) && sort->clone()->fast_equals(*sort) && filter->clone()->fast_equals(*filter),"physical copies retain all constructor fields");
}
}
int main(){try{lemo::test::initialize_planner_conf();lemo::test::physical::owner_run([]{run();});std::cout<<"Native unary physical operators passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
