#include "cspark/execution/query_execution.hpp"
#include "cspark/execution/remove_redundant_projects.hpp"
#include "cspark/execution/remove_redundant_sorts.hpp"
#include "cspark/execution/replace_hash_with_sort_agg.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/unary.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/spark_task/aggregate.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include <map>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *text){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected rejection");}
class Input final:public e::LeafExecNode{
public:
    Input(Attributes output,c::PartitioningPtr partitioning,c::SortOrder::Ordering order={}):output_(std::move(output)),partitioning_(std::move(partitioning)),order_(std::move(order)){}
    Attributes output()const override{return output_;}
    c::PartitioningPtr output_partitioning()const override{return partitioning_;}
    c::SortOrder::Ordering output_ordering()const override{return order_;}
    std::string node_name()const override{return "NativeInputFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf has no children");return std::make_shared<Input>(output_,partitioning_,order_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf has no expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("fixture source is supplied as a native tree");}
private:Attributes output_;c::PartitioningPtr partitioning_;c::SortOrder::Ordering order_;
};
class InputStrategy final:public e::SparkStrategy {
public:
    InputStrategy(c::LogicalPlan::Ptr logical,e::SparkPlan::Ptr physical):logical_(std::move(logical)),physical_(std::move(physical)){}
    Candidates apply(const c::LogicalPlan::Ptr &logical)const override{return logical.get()==logical_.get()?Candidates{physical_}:Candidates{};}
private:c::LogicalPlan::Ptr logical_;e::SparkPlan::Ptr physical_;
};
class Planner final:public e::SparkPlanner {
public:
    std::vector<StrategyPtr> configured;
    std::vector<StrategyPtr> strategies()const override{return configured;}
};
auto attribute(const char *name){return std::make_shared<c::AttributeReference>(name,d::LogicalType::INTEGER);}
auto input(d::Connection &con,const std::string &sql){
    auto statements=con.ExtractStatements(sql);d::unique_ptr<d::LogicalOperator> result;
    con.context->RunFunctionInTransaction([&]{d::Planner planner(*con.context);planner.CreatePlan(std::move(statements.at(0)));result=std::move(planner.plan);});return result;
}
auto execute(d::Connection &con,d::unique_ptr<d::LogicalOperator> plan){plan->ResolveOperatorTypes();auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(plan)));result->Complete();if(result->HasError())result->ThrowError();return result;}
void run(){
    d::DuckDB db(nullptr);d::Connection con(db);auto k=attribute("k"),v=attribute("v");
    auto ordered=std::make_shared<c::SortOrder>(v,c::SortDirection::ascending());
    auto source=std::make_shared<Input>(e::SparkPlan::Attributes{k,v},std::make_shared<c::HashPartitioning>(c::Expression::Children{v},3),c::SortOrder::Ordering{ordered});
    auto renamed=std::make_shared<c::Alias>(v,"renamed");
    auto project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{renamed,k},source);
    auto projected_hash=std::dynamic_pointer_cast<const c::HashPartitioning>(project->output_partitioning());
    check(projected_hash && projected_hash->children()[0]->semantic_equals(*renamed->to_attribute()) &&
        project->output_ordering().size()==1 && project->output_ordering()[0]->child()->semantic_equals(*renamed->to_attribute()),
        "Project aliases propagate both native-independent hash and ordering properties");
    auto drop=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k},source);
    check(std::dynamic_pointer_cast<const c::UnknownPartitioning>(drop->output_partitioning()) &&
        drop->output_partitioning()->num_partitions()==3 && drop->output_ordering().empty(),"dropping key forgets guarantees without collapsing partition count");
    auto repeated=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{renamed,std::make_shared<c::Alias>(v,"again")},source);
    check(repeated->used_inputs().contains(*v) && project->used_inputs().empty(),"source usedInputs counts references by ExprId");
    auto non_null=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(v),source);
    check(!non_null->output()[1]->nullable() && non_null->output()[1]->expr_id()==v->expr_id() &&
        non_null->output_partitioning()==source->output_partitioning() && non_null->output_ordering()==source->output_ordering(),
        "Filter preserves identities/properties while refining direct IsNotNull output");
    auto tolerant=std::make_shared<c::Coalesce>(c::Expression::Children{v,std::make_shared<c::Literal>(d::Value::INTEGER(1))});
    auto tolerant_filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(tolerant),source);
    check(tolerant_filter->output()[1]->nullable(),"null-tolerant chain does not make every reference non-NULL");
    cspark::CatalystExpressionCompiler type_compiler(con,c::AttributeSeq(source->output()));
    auto tolerant_cast=type_compiler.bind_cast(std::make_shared<c::Cast>(tolerant,d::LogicalType::BIGINT));
    auto nested_tolerant_filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(tolerant_cast),source);
    check(nested_tolerant_filter->output()[1]->nullable(),"null-intolerant root above a tolerant child cannot refine its references");
    auto strict_cast=type_compiler.bind_cast(std::make_shared<c::Cast>(v,d::LogicalType::BIGINT));
    auto strict_filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(strict_cast),source);
    check(!strict_filter->output()[1]->nullable(),"fully null-intolerant chain refines referenced attribute");
    auto disjunction=std::make_shared<e::FilterExec>(std::make_shared<c::Or>(std::make_shared<c::IsNotNull>(v),c::Literal::true_literal()),source);
    check(disjunction->output()[1]->nullable(),"IsNotNull inside OR is not a guaranteed top-level conjunct");
    auto filter=std::make_shared<e::FilterExec>(std::make_shared<c::IsNotNull>(renamed->to_attribute()),project);
    cspark::CatalystExpressionCompiler compiler(con,c::AttributeSeq(filter->output()));
    auto order=compiler.bind_order(std::make_shared<c::SortOrder>(filter->output()[0],c::SortDirection::descending(),c::NullOrdering::nulls_last()));
    auto sort=std::make_shared<e::SortExec>(c::SortOrder::Ordering{order},false,filter);
    const std::string rows="SELECT * FROM (VALUES (0::INTEGER,2::INTEGER),(1,NULL),(2,9),(3,3)) t(k,v)";
    auto tree=cspark::compile_native_project(con,*project,input(con,rows),d::TableIndex(1000));
    tree=cspark::compile_native_filter(con,*filter,std::move(tree));tree=cspark::compile_native_sort(con,*sort,std::move(tree));
    check(tree->type==d::LogicalOperatorType::LOGICAL_ORDER_BY && tree->children[0]->type==d::LogicalOperatorType::LOGICAL_FILTER &&
        tree->children[0]->children[0]->type==d::LogicalOperatorType::LOGICAL_PROJECTION,"ordinary operators form one continuous native tree");
    auto result=execute(con,std::move(tree));check(result->RowCount()==3 && result->Collection().GetValue(0,0).GetValue<int>()==9 &&
        result->Collection().GetValue(0,1).GetValue<int>()==3 && result->Collection().GetValue(0,2).GetValue<int>()==2,
        "DuckDB computes aliases, filters NULL and sorts the complete local pipeline");
    auto null_filter=std::make_shared<e::FilterExec>(std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN)),source);
    check(execute(con,cspark::compile_native_filter(con,*null_filter,input(con,rows)))->RowCount()==0,"NULL predicate rejects rows in native Filter");
    auto global=std::make_shared<e::SortExec>(c::SortOrder::Ordering{ordered},true,source);
    check(std::dynamic_pointer_cast<const c::OrderedDistribution>(global->required_child_distribution()[0]) &&
        std::dynamic_pointer_cast<const c::UnspecifiedDistribution>(sort->required_child_distribution()[0]),"Sort separates global distribution requirement from local ordering");
    rejects([&]{cspark::compile_native_sort(con,*global,input(con,rows));},"child distribution");
    auto single=std::make_shared<Input>(e::SparkPlan::Attributes{k,v},std::make_shared<c::SinglePartition>());
    cspark::CatalystExpressionCompiler key_compiler(con,c::AttributeSeq(single->output()));
    for(bool descending:{false,true})for(bool first:{false,true}){
        auto key=key_compiler.bind_order(std::make_shared<c::SortOrder>(v,descending?c::SortDirection::descending():c::SortDirection::ascending(),
            first?c::NullOrdering::nulls_first():c::NullOrdering::nulls_last()));
        e::SortExec sorted({key},true,single);
        auto ordered_rows=execute(con,cspark::compile_native_sort(con,sorted,input(con,rows)));
        check(ordered_rows->RowCount()==4 && ordered_rows->Collection().GetValue(1,first?0:3).IsNull(),
            "native Sort retains explicit NULL placement for both directions");
        check(ordered_rows->Collection().GetValue(1,first?1:0).GetValue<int>()==(descending?9:2),
            "global Sort with already satisfied distribution performs the specified local order");
    }
    e::FilterExec false_filter(c::Literal::false_literal(),source);
    check(execute(con,cspark::compile_native_filter(con,false_filter,input(con,rows)))->RowCount()==0,"FALSE predicate rejects rows in native Filter");
    auto forced=std::make_shared<e::SortExec>(c::SortOrder::Ordering{order},false,filter,1);
    rejects([&]{auto child=cspark::compile_native_project(con,*project,input(con,rows),d::TableIndex(1000));child=cspark::compile_native_filter(con,*filter,std::move(child));cspark::compile_native_sort(con,*forced,std::move(child));},"forced-spill");
    auto empty_project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{},source);
    auto star=cspark::bind_native_count_star(con)->to_aggregate_expression();
    e::aggregate::AggregateExecRequest count;count.child=empty_project;count.aggregate_expressions={star};count.aggregate_attributes={star->result_attribute()};
    count.result_expressions={star->result_attribute()};
    auto empty_columns=cspark::compile_native_project(con,*empty_project,input(con,rows),d::TableIndex(1000));
    check(empty_columns->types.empty(),"zero-column Project keeps a zero-column native schema");
    auto counted=execute(con,cspark::compile_native_aggregate_phase(con,count,std::move(empty_columns),
        {d::TableIndex(1010),d::TableIndex(1011),d::TableIndex(1012),d::TableIndex(1013)},cspark::NativeAggregateDistinctInput::NoDistinct));
    check(counted->Collection().GetValue(0,0).GetValue<int64_t>()==4,"zero-column Project preserves row multiplicity for downstream CountStar");
    uint64_t next_index=1000;
    cspark::NativeTaskRegionOptions region_options;
    region_options.allocate_index=[&]{return d::TableIndex(next_index++);};
    int input_calls=0;
    const cspark::NativeTaskInputBinding binding{source,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){++input_calls;return input(connection,rows+" ORDER BY v ASC NULLS FIRST");}};
    auto region=cspark::compile_native_task_region(con,sort,{binding},region_options);
    check(input_calls==1 && region->type==d::LogicalOperatorType::LOGICAL_PROJECTION && region->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"Task region compiles continuous physical tree with one explicit input occurrence");
    check(execute(con,std::move(region))->RowCount()==3,"compiled Task region executes the whole local pipeline");
    // A long IN remains a native expression in one Task region; DuckDB may
    // optimize it into its own local MARK join. No framework boundary is added.
    cspark::CatalystExpressionCompiler in_compiler(con,c::AttributeSeq(source->output()));
    c::Expression::Children candidates{std::make_shared<c::Literal>(d::Value::INTEGER(2)),
        std::make_shared<c::Literal>(d::Value::INTEGER(9)),std::make_shared<c::Literal>(d::Value::INTEGER(2)),
        std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER))};
    for(int candidate=20;candidate<40;++candidate)candidates.push_back(std::make_shared<c::Literal>(d::Value::INTEGER(candidate)));
    auto membership=in_compiler.bind_in(std::make_shared<c::In>(v,std::move(candidates)));
    auto member=std::make_shared<c::Alias>(membership,"member");
    auto member_project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k,member},source);
    auto member_filter=std::make_shared<e::FilterExec>(member->to_attribute(),member_project);
    const auto membership_calls_before=input_calls;
    auto member_tree=cspark::compile_native_task_region(con,member_filter,{binding},region_options);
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
        auto set_membership=in_compiler.bind_in_set(std::make_shared<c::InSet>(v,c::LiteralValueSet(std::move(raw_values))));
        const auto raw_hash=set_membership->hset().hash_code();
        auto set_member=std::make_shared<c::Alias>(set_membership,"set_member");
        auto set_project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k,set_member},source);
        auto set_filter=std::make_shared<e::FilterExec>(set_member->to_attribute(),set_project);
        const auto before_input_calls=input_calls;
        auto set_tree=cspark::compile_native_task_region(con,set_filter,{binding},region_options);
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
    rejects([&]{cspark::compile_native_task_region(con,sort,{},region_options);},"Unsupported physical node");
    auto wrong_binding=binding;wrong_binding.boundary=source->clone();
    rejects([&]{cspark::compile_native_task_region(con,sort,{wrong_binding},region_options);},"Unsupported physical node");
    const auto calls_before=input_calls;
    rejects([&]{cspark::compile_native_task_region(con,global,{binding},region_options);},"unmet physical");
    check(input_calls==calls_before,"unprepared global sort fails before constructing native input");
    auto collision=region_options;collision.allocate_index=[] {return d::TableIndex(0);};
    rejects([&]{cspark::compile_native_task_region(con,project,{binding},collision);},"colliding index");
    rejects([&]{cspark::compile_native_task_region(con,sort,{binding,binding},region_options);},"Duplicate physical identity");
    rejects([&]{cspark::compile_native_task_region(con,sort,{binding,wrong_binding},region_options);},"unused input boundary");
    auto pass_through=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k,v},source);
    auto allocating_binding=binding;
    allocating_binding.build=[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &allocate){
        return cspark::compile_native_project(connection,*pass_through,input(connection,rows+" ORDER BY v ASC NULLS FIRST"),allocate());
    };
    check(execute(con,cspark::compile_native_task_region(con,sort,{allocating_binding},region_options))->RowCount()==3,
        "input provider and region share the allocator while preserving native binder index reservations");
    auto deferred=std::make_shared<e::PlanLater>(std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k,v}));
    rejects([&]{cspark::compile_native_task_region(con,deferred,{},region_options);},"PlanLater");
    rejects([&]{auto unresolved=binding;unresolved.boundary=deferred;cspark::compile_native_task_region(con,deferred,{unresolved},region_options);},"PlanLater");
    // A contrived outside producer has unmet requirements. The binding stands
    // for a separately supplied materialized input, never producer replay.
    auto consumer=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{k,v},global);
    check(!e::exchange::ValidateRequirements::validate(*consumer),"outside producer requirement is deliberately unmet in boundary fixture");
    auto materialized=binding;materialized.boundary=global;
    check(execute(con,cspark::compile_native_task_region(con,consumer,{materialized},region_options))->RowCount()==4,
        "Task input boundary stops recursion into outside producer requirements");
    const auto group_order=std::make_shared<c::SortOrder>(k,c::SortDirection::ascending());
    auto sorted_source=std::make_shared<Input>(e::SparkPlan::Attributes{k,v},std::make_shared<c::SinglePartition>(),c::SortOrder::Ordering{group_order});
    const auto logical_source=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{k,v});
    const auto sum=cspark::bind_native_sum(con,v)->to_aggregate_expression();
    const auto logical_group=std::make_shared<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{k,std::make_shared<c::Alias>(sum,"total")},logical_source);
    auto planner=std::make_shared<Planner>();
    auto aggregation=std::make_shared<e::Aggregation>([](e::aggregate::AggregateExecRequest request)->e::SparkPlan::Ptr {
        return std::make_shared<e::aggregate::SortAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,
            request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,
            request.initial_input_buffer_offset,request.result_expressions,request.child);
    },[](const c::Expression::Ptr &key){return key;});
    planner->configured={aggregation,std::make_shared<InputStrategy>(logical_source,sorted_source)};
    auto physical=planner->plan(logical_group).next();
    const std::string grouped_rows="SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(0,4),(2,3),(1,9)) t(k,v) ORDER BY k ASC NULLS FIRST";
    cspark::NativeTaskInputBinding grouped_input{sorted_source,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){return input(connection,grouped_rows);}};
    auto group_region=cspark::compile_native_task_region(con,physical,{grouped_input},region_options);
    check(group_region->type==d::LogicalOperatorType::LOGICAL_PROJECTION && group_region->children[0]->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"SortAggregate declared output order is realized by native order after aggregate");
    auto grouped_result=execute(con,std::move(group_region));
    check(grouped_result->RowCount()==3 && grouped_result->Collection().GetValue(0,0).GetValue<int>()==0 &&
        grouped_result->Collection().GetValue(0,1).GetValue<int>()==1 && grouped_result->Collection().GetValue(0,2).GetValue<int>()==2 &&
        grouped_result->Collection().GetValue(1,2).GetValue<int64_t>()==5,
        "real LP to SparkPlanner and prepared physical region produces ordered native grouped results");
    auto hash_source=std::make_shared<Input>(e::SparkPlan::Attributes{k,v},std::make_shared<c::SinglePartition>());
    std::vector<std::shared_ptr<const e::aggregate::HashAggregateExec>> hash_nodes;
    std::vector<e::aggregate::AggregateExecRequest> hash_requests;
    const auto make_hash=[&](e::aggregate::AggregateExecRequest request,e::aggregate::HashAggregateSupport support){
        return std::make_shared<e::aggregate::HashAggregateExec>(request.required_child_distribution_expressions,request.is_streaming,
            request.num_shuffle_partitions,request.grouping_expressions,request.aggregate_expressions,request.aggregate_attributes,
            request.initial_input_buffer_offset,request.result_expressions,request.child,std::move(support));
    };
    const auto hash_factory=[&](e::aggregate::AggregateExecRequest request)->e::SparkPlan::Ptr {
        auto qualified=cspark::qualify_native_hash_aggregate(con,request);
        auto hash=make_hash(request,std::move(qualified));hash_requests.push_back(request);hash_nodes.push_back(hash);return hash;
    };
    auto hash_strategy=std::make_shared<e::Aggregation>(hash_factory,[](const c::Expression::Ptr &key){return key;});
    auto hash_planner=std::make_shared<Planner>();hash_planner->configured={hash_strategy,std::make_shared<InputStrategy>(logical_source,hash_source)};
    auto hash_physical=hash_planner->plan(logical_group).next();
    check(hash_nodes.size()==2 && hash_physical->output_ordering().empty() && hash_physical->required_child_ordering()[0].empty(),
        "qualified HashAggregate does not request or promise SortAggregate ordering");
    cspark::NativeTaskInputBinding hash_input{hash_source,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){
        return input(connection,"SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(0,4),(2,3),(1,9)) t(k,v)");}};
    check(e::exchange::ValidateRequirements::validate(*hash_physical),"resolved Hash physical tree satisfies source requirements");
    auto hash_region=cspark::compile_native_task_region(con,hash_physical,{hash_input},region_options);
    std::function<bool(const d::LogicalOperator &)> has_order;
    has_order=[&](const d::LogicalOperator &node){if(node.type==d::LogicalOperatorType::LOGICAL_ORDER_BY)return true;for(const auto &child:node.children)if(has_order(*child))return true;return false;};
    check(!has_order(*hash_region),"Hash region adds no input or output Sort");
    auto hash_result=execute(con,std::move(hash_region));std::map<int,int64_t> sums;
    for(size_t row=0;row<hash_result->RowCount();++row)sums[hash_result->Collection().GetValue(0,row).GetValue<int>()]=hash_result->Collection().GetValue(1,row).GetValue<int64_t>();
    check(sums==std::map<int,int64_t>{{0,4},{1,9},{2,5}},"real LP and Hash physical phases execute grouped native states without sorting");
    // Original physical preparation order, compared with optional rules off.
    auto ordered_hash_planner=std::make_shared<Planner>();
    auto ordered_hash_strategy=std::make_shared<e::Aggregation>([&](e::aggregate::AggregateExecRequest request)->e::SparkPlan::Ptr {
        return make_hash(request,cspark::qualify_native_hash_aggregate(con,request));
    },[](const c::Expression::Ptr &key){return key;});
    ordered_hash_planner->configured={ordered_hash_strategy,std::make_shared<InputStrategy>(logical_source,sorted_source)};
    auto ordered_hash=ordered_hash_planner->plan(logical_group).next();
    auto identity_project=std::make_shared<e::ProjectExec>(e::ProjectExec::NamedList{ordered_hash->output()[0],ordered_hash->output()[1]},ordered_hash);
    identity_project->set_logical_link(logical_group);
    auto outer_sort=std::make_shared<e::SortExec>(c::SortOrder::Ordering{std::make_shared<c::SortOrder>(k,c::SortDirection::ascending())},false,identity_project);
    const auto prepare=[&](bool enabled){return e::QueryExecution::prepare_for_execution({
        std::make_shared<e::RemoveRedundantProjects>(enabled),std::make_shared<e::exchange::EnsureRequirements>(),
        std::make_shared<e::ReplaceHashWithSortAgg>(enabled),std::make_shared<e::RemoveRedundantSorts>(enabled)},outer_sort);};
    auto enabled=prepare(true),disabled=prepare(false);
    const auto fused=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(enabled);
    check(fused && fused->child()==sorted_source && fused->aggregate_expressions()[0]->mode()==c::AggregateMode::Complete,
        "physical preparations fuse matching ordered native Partial/Final into Complete and remove redundant Project/Sort");
    const auto filtered_count=std::make_shared<c::AggregateExpression>(cspark::bind_native_count(con,v),
        c::AggregateMode::Complete,false,std::make_shared<c::IsNull>(k));
    const auto unfiltered_count=cspark::bind_native_count_star(con)->to_aggregate_expression();
    const auto filtered_logical=std::make_shared<c::Aggregate>(c::Expression::Children{k},c::Aggregate::AggregateList{
        k,std::make_shared<c::Alias>(filtered_count,"filtered_count"),std::make_shared<c::Alias>(unfiltered_count,"all_count")},logical_source);
    const auto filtered_physical=ordered_hash_planner->plan(filtered_logical).next();
    const std::string filtered_rows="SELECT * FROM (VALUES (NULL::INTEGER,5::INTEGER),(1,9),(1,NULL),(2,3),(2,2),(NULL,NULL)) t(k,v)";
    cspark::NativeTaskInputBinding filtered_input{sorted_source,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){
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
        const auto prepared=e::QueryExecution::prepare_for_execution({std::make_shared<e::exchange::EnsureRequirements>(),
            std::make_shared<e::ReplaceHashWithSortAgg>(replace),std::make_shared<e::RemoveRedundantSorts>()},filtered_physical);
        if(replace) {
            const auto complete=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(prepared);
            check(complete && complete->child()==sorted_source && complete->aggregate_expressions()[0]->filter().has_value() &&
                !complete->aggregate_expressions()[1]->filter(),"Complete fusion restores only the actual filtered Partial update predicate");
        }
        const auto result=execute(con,cspark::compile_native_task_region(con,prepared,{filtered_input},region_options));
        check(bag(result)==bag(filtered_oracle),"enabled and disabled Complete fusion preserve FILTER, NULLs, duplicates and unfiltered aggregates");
    }
    check(e::exchange::ValidateRequirements::validate(*enabled) && e::exchange::ValidateRequirements::validate(*disabled),
        "enabled and disabled optional preparations retain valid distribution and ordering");
    cspark::NativeTaskInputBinding ordered_binding{sorted_source,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){
        return input(connection,"SELECT * FROM (VALUES (2::INTEGER,2::INTEGER),(NULL,5),(0,4),(2,3),(1,9)) t(k,v) ORDER BY k NULLS FIRST");}};
    auto enabled_result=execute(con,cspark::compile_native_task_region(con,enabled,{ordered_binding},region_options));
    auto disabled_result=execute(con,cspark::compile_native_task_region(con,disabled,{ordered_binding},region_options));
    check(enabled_result->RowCount()==4 && enabled_result->Collection().GetValue(0,0).IsNull() &&
        enabled_result->Collection().GetValue(1,0).GetValue<int64_t>()==5 &&
        enabled_result->Collection().GetValue(0,1).GetValue<int>()==0 &&
        enabled_result->Collection().GetValue(0,3).GetValue<int>()==2 &&
        enabled_result->Collection().GetValue(1,3).GetValue<int64_t>()==5,"native prepared aggregate retains NULL/duplicate groups and required output ordering");
    check(disabled_result->RowCount()==enabled_result->RowCount(),"optional preparation result cardinality matches baseline");
    for(size_t row=0;row<enabled_result->RowCount();++row)for(size_t column=0;column<2;++column)
        check(d::Value::NotDistinctFrom(enabled_result->Collection().GetValue(column,row),disabled_result->Collection().GetValue(column,row)),
            "optional physical rules preserve exact ordered native results");
    const auto hash=std::dynamic_pointer_cast<const e::aggregate::HashAggregateExec>(hash_physical);
    auto resolved_hash_request=hash_requests.back();resolved_hash_request.child=hash->child();
    check(hash->clone()->fast_equals(*hash) && hash->all_attributes().size()==hash->child()->output().size()+3,
        "Hash copies preserve frozen qualification and source allAttributes layout");
    check(hash->same_result(*hash->clone()),"Hash inherited canonicalization uses complete source attributes");
    check(hash->to_sort_aggregate()->required_child_ordering()[0].size()==1,"source Hash-to-Sort metadata conversion retains aggregate constructor fields");
    auto invalid_support=hash->native_support();invalid_support.supported=false;
    rejects([&]{make_hash(resolved_hash_request,invalid_support);},"qualified native");
    auto stale_support=hash->native_support();stale_support.engine_build+="-changed";
    auto stale_hash=make_hash(resolved_hash_request,stale_support);
    rejects([&]{cspark::compile_native_task_region(con,stale_hash,{hash_input},region_options);},"qualification changed");
    auto cast_key=std::make_shared<c::AttributeReference>("different_type",d::LogicalType::BIGINT);
    rejects([&]{hash->transform_expressions_down([&](const c::Expression::Ptr &expression)->std::optional<c::Expression::Ptr>{
        if(const auto *attribute=dynamic_cast<const c::Attribute *>(expression.get());attribute && attribute->expr_id()==k->expr_id())return cast_key;
        return {};});},"qualified native");
    auto partitioned_source=std::make_shared<Input>(e::SparkPlan::Attributes{k,v},std::make_shared<c::HashPartitioning>(c::Expression::Children{k},3));
    auto key_alias=std::make_shared<c::Alias>(k,"key_alias");
    e::aggregate::AggUtils alias_hash_planner([&](e::aggregate::AggregateExecRequest request)->e::SparkPlan::Ptr {
        return make_hash(request,cspark::qualify_native_hash_aggregate(con,request));
    });
    auto alias_hash=alias_hash_planner.plan_aggregate_without_distinct({k},{sum},{key_alias,std::make_shared<c::Alias>(sum->result_attribute(),"total")},partitioned_source)[0];
    auto alias_partition=std::dynamic_pointer_cast<const c::HashPartitioning>(alias_hash->output_partitioning());
    check(alias_partition && alias_partition->num_partitions()==3 && alias_partition->children()[0]->semantic_equals(*key_alias->to_attribute()),
        "Hash final result aliases preserve declared partition keys without changing parallelism");
    auto collated_key=std::make_shared<c::AttributeReference>("s",d::LogicalType::VARCHAR_COLLATION("nocase"));
    auto collated_input=std::make_shared<Input>(e::SparkPlan::Attributes{collated_key,v},std::make_shared<c::SinglePartition>());
    e::aggregate::AggregateExecRequest unprepared_group;unprepared_group.grouping_expressions={collated_key};unprepared_group.child=collated_input;
    rejects([&]{cspark::qualify_native_hash_aggregate(con,unprepared_group);},"prepared grouping keys");
    auto collated_logical_input=std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{collated_key,v});
    auto collated_count=cspark::bind_native_count_star(con)->to_aggregate_expression();
    auto collated_aggregate=std::make_shared<c::Aggregate>(c::Expression::Children{collated_key},c::Aggregate::AggregateList{
        collated_key,std::make_shared<c::Alias>(collated_count,"n")},collated_logical_input);
    auto prepared_collation=cspark::prepare_native_aggregate_grouping(con,collated_aggregate);
    auto collated_planner=std::make_shared<Planner>();collated_planner->configured={hash_strategy,
        std::make_shared<InputStrategy>(collated_logical_input,collated_input)};
    auto collated_physical=collated_planner->plan(prepared_collation).next();
    auto settings=con.Query("SET threads=1");check(!settings->HasError(),"representative ordering fixture fixes native threads");
    cspark::NativeTaskInputBinding collated_binding{collated_input,[&](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){
        return input(connection,"SELECT s COLLATE nocase AS s,0::INTEGER AS v FROM (VALUES ('Z'::VARCHAR),('z')) t(s)");
    }};
    auto collated_result=execute(con,cspark::compile_native_task_region(con,collated_physical,{collated_binding},region_options));
    check(collated_result->RowCount()==1 && collated_result->Collection().GetValue(0,0).GetValue<std::string>()=="Z" &&
        collated_result->Collection().GetValue(1,0).GetValue<int64_t>()==2,
        "prepared collation keys and representative outputs execute through Hash LP, planner and native region");
    auto empty_hash_input=hash_input;
    empty_hash_input.build=[](d::Connection &connection,const cspark::NativeTaskIndexAllocator &){return input(connection,"SELECT NULL::INTEGER k,NULL::INTEGER v WHERE false");};
    check(execute(con,cspark::compile_native_task_region(con,hash_physical,{empty_hash_input},region_options))->RowCount()==0,
        "Hash grouped empty input emits no rows through the complete native region");
    auto global_count_logical=std::make_shared<c::Aggregate>(c::Expression::Children{},c::Aggregate::AggregateList{
        std::make_shared<c::Alias>(collated_count,"count")},logical_source);
    auto global_count_physical=hash_planner->plan(global_count_logical).next();
    auto global_count_result=execute(con,cspark::compile_native_task_region(con,global_count_physical,{empty_hash_input},region_options));
    check(global_count_result->RowCount()==1 && global_count_result->Collection().GetValue(0,0).GetValue<int64_t>()==0,
        "Hash global empty input uses native aggregate initialization and finalization");
    check(project->clone()->fast_equals(*project) && sort->clone()->fast_equals(*sort) && filter->clone()->fast_equals(*filter),"physical copies retain all constructor fields");
}
}
int main(){try{run();std::cout<<"Native unary physical operators passed\n";return 0;}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
