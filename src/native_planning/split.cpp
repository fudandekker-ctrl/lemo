#include "cspark/native_planning/stage.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/native_planning/range.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_cross_product.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include "partial.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/native_planning/task.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/database.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/operator/logical_get.hpp>
#include <duckdb/planner/operator/logical_comparison_join.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_top_n.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_distinct.hpp>
#include <duckdb/planner/operator/logical_set_operation.hpp>
#include <duckdb/planner/operator/logical_materialized_cte.hpp>
#include <duckdb/planner/operator/logical_cteref.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <algorithm>
#include <map>
#include <set>
#include <limits>
#include <stdexcept>

namespace cspark {
namespace {
namespace d = duckdb;
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("native Stage split: ") + message);
}
bool partition_local(d::LogicalOperator &op) {
    using O = d::LogicalOperatorType;
    if (op.type == O::LOGICAL_GET) return op.children.empty();
    return (op.type == O::LOGICAL_FILTER || op.type == O::LOGICAL_PROJECTION || native_partial_aggregate(op)) &&
        op.children.size() == 1 && partition_local(*op.children[0]);
}
bool total_row_local(d::LogicalOperator &node) {
    using O=d::LogicalOperatorType;
    if(node.type==O::LOGICAL_GET){const auto &get=node.Cast<d::LogicalGet>();return node.children.empty() && !get.function.filter_pushdown && !get.dynamic_filters;}
    if((node.type!=O::LOGICAL_FILTER && node.type!=O::LOGICAL_PROJECTION) || node.children.size()!=1)return false;
    bool total=true;d::LogicalOperatorVisitor::EnumerateExpressions(node,[&](d::unique_ptr<d::Expression> *value){total=total && !(*value)->CanThrow() && !(*value)->IsVolatile() && (*value)->IsConsistent();});
    return total && total_row_local(*node.children[0]);
}
bool total_side_key(const d::Expression &expression,d::LogicalOperator &child) {
    if(expression.CanThrow() || expression.IsVolatile() || !expression.IsConsistent())return false;
    const auto bindings=child.GetColumnBindings();bool found=false,valid=true;
    d::ExpressionIterator::VisitExpression<d::BoundColumnRefExpression>(expression,[&](const auto &ref){
        found=true;valid=valid && !ref.Depth() && std::find(bindings.begin(),bindings.end(),ref.Binding())!=bindings.end();
    });
    return found && valid;
}
bool materialize_join_key(d::Connection &connection,NativeLogicalPlan &plan,d::Binder &binder,uint32_t buckets) {
    using O=d::LogicalOperatorType;auto *node=plan.root.get();
    while(node->children.size()==1 && (node->type==O::LOGICAL_PROJECTION || node->type==O::LOGICAL_FILTER || node->type==O::LOGICAL_AGGREGATE_AND_GROUP_BY))node=node->children[0].get();
    if(node->type!=O::LOGICAL_COMPARISON_JOIN || node->children.size()!=2)return false;
    auto &join=node->Cast<d::LogicalComparisonJoin>();using J=d::JoinType;
    if(join.join_type!=J::INNER && join.join_type!=J::LEFT && join.join_type!=J::RIGHT && join.join_type!=J::OUTER && join.join_type!=J::SEMI && join.join_type!=J::ANTI && join.join_type!=J::RIGHT_SEMI && join.join_type!=J::RIGHT_ANTI)return false;
    if(!total_row_local(*join.children[0]) || !total_row_local(*join.children[1]))return false;
    const auto existing=native_distribution_requirements(join,buckets,true).front();
    if(existing.children[0].kind==NativeDistributionKind::Hash && existing.children[1].kind==NativeDistributionKind::Hash)return false;
    for(auto &condition:join.conditions){
        if(!condition.IsComparison() || (condition.GetComparisonType()!=d::ExpressionType::COMPARE_EQUAL && condition.GetComparisonType()!=d::ExpressionType::COMPARE_NOT_DISTINCT_FROM))continue;
        const auto &left=condition.GetLHS(),&right=condition.GetRHS();
        if(left.GetReturnType()!=right.GetReturnType() || !native_join_hash_type(left.GetReturnType(),true) || !total_side_key(left,*join.children[0]) || !total_side_key(right,*join.children[1]))continue;
        const auto old_types=plan.root->types;
        // Keep every original child field at the same position. Freeze implicit
        // Join maps before appending hidden keys (projection_placement invariant).
        for(size_t side=0;side<2;++side){
            auto &key=side?condition.RightReference():condition.LeftReference();
            if(key->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF)continue;
            auto &child=join.children[side];const auto old_bindings=child->GetColumnBindings();
            auto &map=side?join.right_projection_map:join.left_projection_map;
            if(map.empty())for(size_t i=0;i<old_bindings.size();++i)map.emplace_back(i);
            d::vector<d::unique_ptr<d::Expression>> fields;
            for(size_t i=0;i<old_bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(child->types[i],old_bindings[i]));
            const auto key_type=key->GetReturnType();fields.push_back(key->Copy());
            const auto index=binder.GenerateTableIndex();
            auto projection=d::make_uniq<d::LogicalProjection>(index,std::move(fields));
            projection->children.push_back(std::move(child));projection->ResolveOperatorTypes();child=std::move(projection);
            d::vector<d::ColumnBinding> visible;const auto replacement=child->GetColumnBindings();
            visible.insert(visible.end(),replacement.begin(),replacement.begin()+old_bindings.size());
            d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,visible);replacer.stop_operator=*child;replacer.VisitOperator(*plan.root);
            key=d::make_uniq<d::BoundColumnRefExpression>(key_type,replacement.back());
        }
        // Scan proxies have no dynamic pushdown targets; min/max metadata can
        // still refer to the old key expression and must not survive this rewrite.
        join.filter_pushdown.reset();plan.root->ResolveOperatorTypes();
        require(plan.root->types==old_types,"hidden Join key changed public output types");
        d::Planner::VerifyPlan(*connection.context,plan.root);return true;
    }
    return false;
}
void flip_join_preserving_output(d::Connection &connection,NativeLogicalPlan &plan,d::LogicalComparisonJoin &join,d::Binder &binder) {
    // Adapt pinned build_probe_side_optimizer.cpp::FlipChildren. The native
    // Binder already reserved indexes above this copied graph.
    const auto old_bindings=plan.root->GetColumnBindings();const auto old_types=plan.root->types;
    require(plan.names.size()==old_bindings.size() && old_types.size()==old_bindings.size(),"Auto Join output signature");
    // Planning proxies opt out of scan filter pushdown, so no dynamic target
    // set exists. The kernel can still attach RHS min/max/perfect-hash info
    // without probe targets; discard that direction-specific optimization.
    join.filter_pushdown.reset();
    std::swap(join.children[0],join.children[1]);join.join_type=d::InverseJoinType(join.join_type);
    for(auto &condition:join.conditions){require(condition.IsComparison(),"Auto Join flip requires comparison conditions");auto left=condition.RightReference()->Copy(),right=condition.LeftReference()->Copy();condition=d::JoinCondition(std::move(left),std::move(right),d::FlipComparisonExpression(condition.GetComparisonType()));}
    std::swap(join.left_projection_map,join.right_projection_map);
    plan.root->ResolveOperatorTypes();
    d::vector<d::unique_ptr<d::Expression>> output;
    const auto available=plan.root->GetColumnBindings();
    for(size_t i=0;i<old_bindings.size();++i){require(std::find(available.begin(),available.end(),old_bindings[i])!=available.end(),"Auto Join flip lost output binding");output.push_back(d::make_uniq<d::BoundColumnRefExpression>(plan.names[i],old_types[i],old_bindings[i]));}
    auto restore=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(output));restore->children.push_back(std::move(plan.root));restore->ResolveOperatorTypes();plan.root=std::move(restore);
    require(plan.root->types==old_types,"Auto Join flip changed output types");d::Planner::VerifyPlan(*connection.context,plan.root);
}
bool null_extension_pipeline(d::LogicalOperator &op) {
    using O = d::LogicalOperatorType;
    if (op.type == O::LOGICAL_GET || op.type == O::LOGICAL_DUMMY_SCAN || op.type == O::LOGICAL_EMPTY_RESULT)
        return op.children.empty();
    if ((op.type == O::LOGICAL_FILTER || op.type == O::LOGICAL_PROJECTION) && op.children.size() == 1)
        return null_extension_pipeline(*op.children[0]);
    if (op.type != O::LOGICAL_CROSS_PRODUCT || op.children.size() != 2) return false;
    // DuckDB represents impossible outer matches as a complete retained input
    // crossed with a source-free NULL row. This is not a partition-local proof.
    return (native_fragment_sources(*op.children[0]).empty() || native_fragment_sources(*op.children[1]).empty()) &&
        null_extension_pipeline(*op.children[0]) && null_extension_pipeline(*op.children[1]);
}
void complete_nested_order(d::Connection &owner,ExecutionPlan &plan) {
    // Local/Global candidate pairs are terminal contracts. A derived ordered
    // relation can feed another operator, so retain its exact global TopN but
    // restore full input rows and remove terminal-only optimization metadata.
    bool demoted=false;
    for(auto &stage:plan.stages)if(stage.native_fragment->topn) {
        demoted=true;
        d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
        const auto &fragment=*stage.native_fragment;
        auto graph=restore_native_task_plan(connection,fragment);
        if(fragment.topn->role==NativeTopNRole::Local) {
            require(graph.root->type==d::LogicalOperatorType::LOGICAL_TOP_N && graph.root->children.size()==1,
                "nested local Top-N graph shape");
            auto top=std::move(graph.root);graph.root=std::move(top->children[0]);
        }
        stage.native_fragment=native_task_fragment(serialize_native_fragment(connection,graph),fragment.sources,fragment.output_schema);
    }
    if(demoted) {
        const auto suffix=plan.strategy_reason.find(" / partition-local Top-N candidates ");
        if(suffix!=std::string::npos)plan.strategy_reason.resize(suffix);
        plan.strategy_reason+=" / global Gather / nested ORDER or LIMIT (complete input, candidate pruning disabled)";
    }
}
bool retained_cte(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_MATERIALIZED_CTE || root.type==O::LOGICAL_CTE_REF)return true;
    for(auto &child:root.children)if(retained_cte(*child))return true;
    return false;
}
uint32_t append_stages(ExecutionPlan &target,ExecutionPlan child) {
    uint32_t stage_id=1,exchange_id=1;
    for(const auto &stage:target.stages) {
        stage_id=std::max(stage_id,stage.id+1);
        for(const auto &edge:stage.exchanges)exchange_id=std::max(exchange_id,edge.id+1);
    }
    std::map<uint32_t,uint32_t> stages,exchanges;
    for(const auto &stage:child.stages) {
        stages.emplace(stage.id,stage_id++);
        for(const auto &edge:stage.exchanges)exchanges.emplace(edge.id,exchange_id++);
    }
    const auto result=stages.at(child.result_stage);
    for(auto &stage:child.stages) {
        stage.id=stages.at(stage.id);
        for(auto &edge:stage.exchanges)edge.id=exchanges.at(edge.id);
        for(auto &task:stage.tasks) {
            for(auto &input:task.inputs)if(input.producer)input.producer->stage_id=stages.at(input.producer->stage_id);
            for(auto &port:task.input_ports)if(port.exchange)port.exchange=exchanges.at(port.exchange);
        }
        target.stages.push_back(std::move(stage));
    }
    return result;
}
uint32_t next_edge(const ExecutionPlan &plan) {
    uint32_t result=1;
    for(const auto &stage:plan.stages)for(const auto &edge:stage.exchanges)result=std::max(result,edge.id+1);
    return result;
}
void gather_input(ExecutionPlan &plan,PlanTask &task,uint32_t parent_id,uint32_t port) {
    auto parent=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &stage){return stage.id==parent_id;});
    const auto edge=next_edge(plan);parent->exchanges.push_back({edge,0,ExchangeKind::Gather,1,0});
    PlanInputPort input;input.port=port;input.kind=PartitionReadKind::Gather;input.exchange=edge;
    for(const auto &producer:parent->tasks) {
        input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
        PlanInput block;block.producer=ProducerPartition{parent_id,producer.id,0,0};task.inputs.push_back(std::move(block));
    }
    task.input_ports.push_back(std::move(input));
}
bool exchange_types_supported(const d::vector<d::LogicalType> &types) {
    try {(void)native_intermediate_schema(types);return true;}
    catch(const std::invalid_argument &error) {
        if(std::string(error.what()).find("unsupported native intermediate type: ")==0)return false;
        throw;
    }
}
ExecutionPlan lower_range_order(d::Connection &connection,d::Binder &binder,ExecutionPlan result,
    NativeLogicalPlan &consumer,d::unique_ptr<d::LogicalOperator> &cut,
    const d::vector<d::ColumnBinding> &old_bindings,const d::vector<d::ColumnBinding> &public_bindings,
    const Schema &schema,const Schema &output,uint32_t buckets,const std::vector<NativeTopNKey> &keys,
    const std::vector<NativeSourceFiles> &sources) {
    const auto data_parent=result.result_stage;
    auto &producer=result.stages.back();require(producer.id==data_parent,"range producer must be terminal");
    const auto producer_tasks=producer.tasks;
    std::set<uint32_t> used;for(const auto &source:sources)used.insert(source.source.port);
    const auto allocate=[&](){uint32_t port=1;while(port<=128 && used.count(port))++port;require(port<=128,"no free range input ports");used.insert(port);return port;};
    const auto data_port=allocate(),bounds_port=allocate(),sort_port=allocate();
    const NativeTaskSource data{data_port,"native-range-evaluated-bag",schema};
    Schema bounds_schema{{1,"__cspark_range_low",schema[keys[0].column_index].type,true},{2,"__cspark_range_high",schema[keys[0].column_index].type,true}};
    const NativeTaskSource bounds{bounds_port,"native-range-global-bounds",bounds_schema};
    auto routed_schema=schema;const auto bucket_column=static_cast<uint32_t>(schema.size());
    routed_schema.push_back({bucket_column+1,"__cspark_range_bucket",{},false});
    const NativeTaskSource routed{sort_port,"native-range-routed-bag",routed_schema};
    for(const auto &source:{data,bounds,routed})register_native_fragment_source(connection,native_source_definition(source));
    const auto key_type=native_source_definition(data).types[keys[0].column_index];register_native_range_bucket(connection,key_type);
    // Relation construction initializes columns through ClientContext's lock.
    // Build all parsed inputs outside RunFunctionInTransaction; inside the
    // transaction only Binder::Bind may run. The two data uses own separate ASTs.
    auto data_query=connection.TableFunction(native_source_function(data_port))->GetQueryNode();
    auto route_data_query=data_query->Copy();
    auto bounds_query=connection.TableFunction(native_source_function(bounds_port))->GetQueryNode();
    auto sorted_query=connection.TableFunction(native_source_function(sort_port))->GetQueryNode();
    const auto input=[&](d::unique_ptr<d::QueryNode> query){auto child=d::Binder::CreateBinder(*connection.context,&binder);auto bound=child->Bind(*query);bound.plan->ResolveOperatorTypes();return std::move(bound.plan);};
    NativeLogicalPlan bounds_graph,route_graph;
    NativeRangeContract bounds_contract{NativeRangeRole::Bounds,buckets,data_port,0,0,{keys[0]}};
    NativeRangeContract route_contract{NativeRangeRole::Route,buckets,data_port,bounds_port,bucket_column,keys};
    NativeRangeContract sort_contract{NativeRangeRole::Sort,buckets,sort_port,0,bucket_column,keys};
    connection.context->RunFunctionInTransaction([&]{
        auto child=input(std::move(data_query));const auto bindings=child->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> aggregates;
        d::FunctionBinder functions(binder);
        for(const auto *name:{"min","max"}){auto &entry=d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main",d::Identifier(name)));auto function=entry.functions.GetFunctionByArguments(*connection.context,{key_type});d::vector<d::unique_ptr<d::Expression>> arguments;arguments.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,bindings[keys[0].column_index]));aggregates.push_back(functions.BindAggregateFunction(std::move(function),std::move(arguments)));}
        auto aggregate=d::make_uniq<d::LogicalAggregate>(binder.GenerateTableIndex(),binder.GenerateTableIndex(),std::move(aggregates));aggregate->children.push_back(std::move(child));aggregate->ResolveOperatorTypes();bounds_graph.root=std::move(aggregate);bounds_graph.names={d::Identifier(bounds_schema[0].name),d::Identifier(bounds_schema[1].name)};bounds_graph.types=bounds_graph.root->types;
        auto left=input(std::move(route_data_query)),right=input(std::move(bounds_query));const auto left_bindings=left->GetColumnBindings(),right_bindings=right->GetColumnBindings();
        d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<schema.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(left->types[i],left_bindings[i]));
        d::vector<d::unique_ptr<d::Expression>> args;args.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,left_bindings[keys[0].column_index]));for(size_t i=0;i<2;++i)args.push_back(d::make_uniq<d::BoundColumnRefExpression>(key_type,right_bindings[i]));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(buckets)));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(keys[0].descending)));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(keys[0].nulls_first)));
        fields.push_back(d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(native_range_bucket_function(key_type)),std::move(args),nullptr));
        auto projection=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(fields));projection->children.push_back(d::make_uniq<d::LogicalCrossProduct>(std::move(left),std::move(right)));projection->ResolveOperatorTypes();route_graph.root=std::move(projection);route_graph.types=route_graph.root->types;for(const auto &field:routed_schema)route_graph.names.emplace_back(field.name);
        cut=input(std::move(sorted_query));const auto replacements=cut->GetColumnBindings();d::vector<d::ColumnBinding> visible(replacements.begin(),replacements.begin()+old_bindings.size());
        d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,visible);replacer.VisitOperator(*consumer.root);
        auto *order=consumer.root.get();while(order->type==d::LogicalOperatorType::LOGICAL_PROJECTION)order=order->children[0].get();require(order->type==d::LogicalOperatorType::LOGICAL_ORDER_BY,"range requires terminal actual ORDER");order->Cast<d::LogicalOrder>().projection_map.clear();consumer.root->ResolveOperatorTypes();
        d::vector<d::unique_ptr<d::Expression>> outputs;
        for(size_t i=0;i<public_bindings.size();++i){auto binding=public_bindings[i];const auto found=std::find(old_bindings.begin(),old_bindings.end(),binding);if(found!=old_bindings.end())binding=visible[found-old_bindings.begin()];outputs.push_back(d::make_uniq<d::BoundColumnRefExpression>(consumer.names[i],consumer.types[i],binding));}
        auto restore=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(outputs));restore->children.push_back(std::move(consumer.root));restore->ResolveOperatorTypes();consumer.root=std::move(restore);d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    const auto bounds_id=data_parent+1,route_id=bounds_id+1,sort_id=route_id+1;
    const auto gather=next_edge(result);producer.exchanges.push_back({gather,0,ExchangeKind::Gather,1,0});
    PlanStage bounds_stage;bounds_stage.id=bounds_id;bounds_stage.native_fragment=native_task_fragment(serialize_native_range_fragment(connection,bounds_graph,bounds_contract),{data},bounds_schema);
    PlanTask bounds_task;bounds_task.id=0;PlanInputPort gathered;gathered.port=data_port;gathered.kind=PartitionReadKind::Gather;gathered.exchange=gather;
    for(const auto &task:producer_tasks){gathered.inputs.push_back(static_cast<uint32_t>(bounds_task.inputs.size()));PlanInput block;block.producer=ProducerPartition{data_parent,task.id,0,0};bounds_task.inputs.push_back(block);}bounds_task.input_ports.push_back(std::move(gathered));bounds_task.output_ports={{0,OutputLayout::Single,1,0,0}};bounds_stage.tasks.push_back(std::move(bounds_task));bounds_stage.exchanges.push_back({gather+1,0,ExchangeKind::Broadcast,1,0});
    PlanStage route_stage;route_stage.id=route_id;route_stage.native_fragment=native_task_fragment(serialize_native_range_fragment(connection,route_graph,route_contract),{data,bounds},routed_schema);route_stage.exchanges.push_back({gather+2,0,ExchangeKind::Range,buckets,routed_schema.back().id});
    for(const auto &task:producer_tasks){PlanTask route;route.id=static_cast<uint32_t>(route_stage.tasks.size());PlanInput block;block.producer=ProducerPartition{data_parent,task.id,0,0};route.inputs.push_back(block);block.producer=ProducerPartition{bounds_id,0,0,0};route.inputs.push_back(block);PlanInputPort rows;rows.port=data_port;rows.kind=PartitionReadKind::Narrow;rows.inputs={0};PlanInputPort extrema;extrema.port=bounds_port;extrema.kind=PartitionReadKind::Broadcast;extrema.exchange=gather+1;extrema.inputs={1};route.input_ports={rows,extrema};route.output_ports={{0,OutputLayout::Range,buckets,0,routed_schema.back().id}};route_stage.tasks.push_back(std::move(route));}
    PlanStage sorted;sorted.id=sort_id;sorted.native_fragment=native_task_fragment(serialize_native_range_fragment(connection,consumer,sort_contract),{routed},output);
    for(uint32_t bucket=0;bucket<buckets;++bucket){PlanTask task;task.id=bucket;PlanInputPort rows;rows.port=sort_port;rows.kind=PartitionReadKind::Shuffle;rows.exchange=gather+2;for(const auto &producer:route_stage.tasks){rows.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));PlanInput block;block.producer=ProducerPartition{route_id,producer.id,bucket,0};task.inputs.push_back(block);}task.input_ports.push_back(std::move(rows));task.output_ports={{0,OutputLayout::Single,1,0,0}};sorted.tasks.push_back(std::move(task));}
    result.stages.push_back(std::move(bounds_stage));result.stages.push_back(std::move(route_stage));result.stages.push_back(std::move(sorted));result.result_stage=sort_id;result.strategy_reason+=" / shared min/max bounds / Range Shuffle / terminal partition sort / ordered range delivery";validate_plan(result);return result;
}
std::optional<NativeJoinDecision> auto_broadcast_candidate(d::LogicalOperator &root,const std::vector<NativeSourceFiles> &sources,uint32_t buckets,const NativeJoinSelector &selector) {
    if(!selector)return {};
    auto *node=&root;using O=d::LogicalOperatorType;
    while((node->type==O::LOGICAL_PROJECTION || node->type==O::LOGICAL_FILTER) && node->children.size()==1)node=node->children[0].get();
    if(node->type!=O::LOGICAL_COMPARISON_JOIN || node->children.size()!=2)return {};
    const auto &join=node->Cast<d::LogicalComparisonJoin>();using J=d::JoinType;
    if((join.join_type!=J::INNER && join.join_type!=J::SEMI && join.join_type!=J::RIGHT_SEMI) || !total_row_local(*node->children[0]) || !total_row_local(*node->children[1]) || !std::all_of(join.conditions.begin(),join.conditions.end(),[](const auto &condition){return condition.IsComparison();}))return {};
    const auto demands=native_distribution_requirements(*node,buckets,true).front();
    if(demands.children.size()!=2 || demands.children[0].kind!=NativeDistributionKind::Hash || demands.children[1].kind!=NativeDistributionKind::Hash || !exchange_types_supported(node->children[0]->types) || !exchange_types_supported(node->children[1]->types))return {};
    const auto left=native_fragment_sources(*node->children[0]),right=native_fragment_sources(*node->children[1]);
    if(left.size()!=1 || right.size()!=1 || left[0].port==right[0].port)return {};
    NativeJoinFacts facts;facts.buckets=buckets;
    for(size_t side=0;side<2;++side){const auto port=side?right[0].port:left[0].port;const auto source=std::find_if(sources.begin(),sources.end(),[&](const auto &value){return value.source.port==port;});require(source!=sources.end(),"Auto source statistics missing");facts.sides[side].port=port;facts.sides[side].statistics=source->statistics;facts.sides[side].build_allowed=join.join_type==J::INNER || (side==1 && join.join_type==J::SEMI) || (side==0 && join.join_type==J::RIGHT_SEMI);}
    auto decision=selector(facts);if(decision){const auto side=decision->build_port==facts.sides[0].port?0:decision->build_port==facts.sides[1].port?1:2;require(side<2 && facts.sides[side].build_allowed,"Auto Join selector returned illegal build source");}
    return decision;
}
bool split_window_groups(d::Connection &connection,NativeLogicalPlan &consumer,
    d::unique_ptr<d::LogicalOperator> &slot,d::Binder &binder) {
    auto &window=slot->Cast<d::LogicalWindow>();
    std::vector<std::vector<size_t>> groups;
    for(size_t i=0;i<window.expressions.size();++i) {
        const auto &expression=window.expressions[i]->Cast<d::BoundWindowExpression>();
        auto found=std::find_if(groups.begin(),groups.end(),[&](const auto &group) {
            return expression.PartitionsAreEquivalent(window.expressions[group[0]]->template Cast<d::BoundWindowExpression>());
        });
        if(found==groups.end())groups.push_back({i});else found->push_back(i);
    }
    if(groups.size()<2)return false;
    // Splitting creates real intermediate fields. Do not expose unsupported
    // HUGEINT SUM states merely because a later outer CAST is public.
    try {(void)native_intermediate_schema(window.types);}catch(const std::invalid_argument &){return false;}
    const auto old_bindings=window.GetColumnBindings();const auto old_types=window.types;
    const auto input_width=old_types.size()-window.expressions.size();
    auto original=std::move(slot);auto &source=original->Cast<d::LogicalWindow>();
    auto child=std::move(source.children[0]);
    std::vector<d::ColumnBinding> result_bindings=std::vector<d::ColumnBinding>(old_bindings.begin(),old_bindings.end());
    connection.context->RunFunctionInTransaction([&] {
        for(const auto &group:groups) {
            const auto index=binder.GenerateTableIndex();auto node=d::make_uniq<d::LogicalWindow>(index);
            for(size_t i=0;i<group.size();++i) {
                node->expressions.push_back(std::move(source.expressions[group[i]]));
                result_bindings[input_width+group[i]]=d::ColumnBinding(index,d::ProjectionIndex(i));
            }
            node->children.push_back(std::move(child));node->ResolveOperatorTypes();child=std::move(node);
        }
        d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<old_types.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(old_types[i],result_bindings[i]));
        auto project=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(fields));
        project->children.push_back(std::move(child));project->ResolveOperatorTypes();slot=std::move(project);
        d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,slot->GetColumnBindings());
        replacer.stop_operator=slot.get();replacer.VisitOperator(*consumer.root);
        consumer.root->ResolveOperatorTypes();d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    return true;
}
ExecutionPlan complete_native_region(d::Connection &connection,NativeLogicalPlan &consumer,
    const std::vector<NativeSourceFiles> &sources,Schema output,uint32_t buckets,const char *reason,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
    PlanTask task;task.id=0;std::vector<NativeTaskSource> inputs;
    for(const auto &source:sources) {
        const bool shared=!source.object_uris.empty() && source.files.empty() &&
            std::all_of(source.object_uris.begin(),source.object_uris.end(),[](const auto &uri){return uri.rfind("file://",0)==0;});
        if(!shared) {
            auto statement=d::make_uniq<d::SelectStatement>();
            statement->node=connection.TableFunction(native_source_function(source.source.port))->GetQueryNode();
            auto producer=plan_native_query(connection,std::move(statement));
            auto child=lower_native_query(connection,producer,{source},source.source.schema,buckets,strategy,join_selector);
            const auto parent=append_stages(result,std::move(child));
            gather_input(result,task,parent,source.source.port);inputs.push_back(source.source);continue;
        }
        PlanInputPort port;port.port=source.source.port;port.kind=PartitionReadKind::Source;
        for(const auto &group:native_source_partition_groups(source))for(const auto &input:group) {
            port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));task.inputs.push_back(input);
        }
        task.input_ports.push_back(std::move(port));inputs.push_back(source.source);
    }
    PlanStage final;final.id=result.stages.empty()?1:result.stages.back().id+1;
    final.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),std::move(inputs),std::move(output));
    // Preserve the native graph's existing contract. This single Task receives
    // Shared fixed files can be read directly. A complete domain does not
    // require a scan-and-copy Stage merely to make shared files accessible.
    task.output_ports={{0,OutputLayout::Single,1,0,0}};final.tasks.push_back(std::move(task));
    result.result_stage=final.id;result.stages.push_back(std::move(final));
    result.strategy_reason=reason;
    validate_plan(result);return result;
}
bool contains_set_operations(d::LogicalOperator &root) {
    using O=d::LogicalOperatorType;
    if(root.type==O::LOGICAL_INTERSECT || root.type==O::LOGICAL_EXCEPT)return true;
    for(auto &child:root.children)if(contains_set_operations(*child))return true;
    return false;
}
ExecutionPlan complete_cte_region(d::Connection &connection,NativeLogicalPlan &consumer,
    const std::vector<NativeSourceFiles> &sources,Schema output,uint32_t buckets,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    auto result=complete_native_region(connection,consumer,sources,std::move(output),buckets,
        "native materialized CTE region / complete Gather / one shared producer per Attempt",strategy,join_selector);
    require(result.stages.back().native_fragment->composition,"retained CTE requires composition capability");
    return result;
}
d::unique_ptr<d::LogicalOperator> *materialized_slot(d::unique_ptr<d::LogicalOperator> &root) {
    if(root->type==d::LogicalOperatorType::LOGICAL_MATERIALIZED_CTE)return &root;
    for(auto &child:root->children)if(auto slot=materialized_slot(child))return slot;
    return nullptr;
}
unsigned __int128 decimal_capacity(uint8_t width) {
    unsigned __int128 value=1;for(uint8_t i=0;i<width;++i)value*=10;
    return value-1;
}
std::optional<unsigned __int128> cte_decimal_magnitude(const d::Expression &expression) {
    const auto &type=expression.GetReturnType();
    if(type.id()!=d::LogicalTypeId::DECIMAL)return {};
    if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT &&
        expression.Cast<d::BoundConstantExpression>().GetValue().IsNull())return 0;
    if(d::BoundCastExpression::IsCast(expression)) {
        const auto &call=expression.Cast<d::BoundFunctionExpression>();
        const auto &child=d::BoundCastExpression::Child(call);
        if(child.GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT &&
            child.Cast<d::BoundConstantExpression>().GetValue().IsNull())return 0;
        if(child.GetReturnType().id()!=d::LogicalTypeId::DECIMAL)return {};
        const auto maximum=cte_decimal_magnitude(child);
        if(!maximum)return {};
        const auto from=d::DecimalType::GetScale(child.GetReturnType()),to=d::DecimalType::GetScale(type);
        unsigned __int128 factor=1;
        for(uint8_t i=0;i<(from>to?from-to:to-from);++i)factor*=10;
        // Absolute rounding error is bounded by rounding away from zero.
        // Test before multiplying, including for narrowing DECIMAL casts.
        const auto capacity=decimal_capacity(d::DecimalType::GetWidth(type));
        if(to>=from) {
            if(*maximum>capacity/factor)return {};
            return *maximum*factor;
        }
        const auto rounded=*maximum/factor+(*maximum%factor!=0);
        return rounded<=capacity?std::optional<unsigned __int128>{rounded}:std::nullopt;
    }
    if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_CASE) {
        const auto &value=expression.Cast<d::BoundCaseExpression>();
        auto maximum=cte_decimal_magnitude(value.Else());if(!maximum)return {};
        for(const auto &branch:value.CaseChecks()) {
            const auto part=cte_decimal_magnitude(*branch.then_expr);if(!part)return {};
            maximum=std::max(*maximum,*part);
        }
        return maximum;
    }
    return decimal_capacity(d::DecimalType::GetWidth(type));
}
bool total_cte_expression(const d::Expression &expression) {
    if(expression.IsVolatile())return false;
    if(!expression.CanThrow())return true;
    if(expression.GetExpressionClass()==d::ExpressionClass::BOUND_FUNCTION) {
        const auto &call=expression.Cast<d::BoundFunctionExpression>();
        // A default-null-handling cast of a constant NULL never invokes the
        // fallible conversion. Keep arbitrary casts and custom NULL handlers out.
        if(d::BoundCastExpression::IsCast(expression) &&
            call.Function().GetNullHandling()==d::FunctionNullHandling::DEFAULT_NULL_HANDLING &&
            d::BoundCastExpression::Child(call).GetExpressionClass()==d::ExpressionClass::BOUND_CONSTANT &&
            d::BoundCastExpression::Child(call).Cast<d::BoundConstantExpression>().GetValue().IsNull())return true;
        if(d::BoundCastExpression::IsCast(expression) &&
            call.Function().GetNullHandling()==d::FunctionNullHandling::DEFAULT_NULL_HANDLING &&
            call.GetReturnType().id()==d::LogicalTypeId::DECIMAL &&
            d::BoundCastExpression::Child(call).GetReturnType().id()==d::LogicalTypeId::DECIMAL &&
            total_cte_expression(d::BoundCastExpression::Child(call)) && cte_decimal_magnitude(expression))return true;
        if(call.Function().GetErrorMode()!=d::FunctionErrors::CANNOT_ERROR)return false;
    } else if(expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CASE &&
        expression.GetExpressionClass()!=d::ExpressionClass::BOUND_CONJUNCTION)return false;
    bool total=true;
    d::ExpressionIterator::EnumerateChildren(expression,[&](const d::Expression &child){total=total && total_cte_expression(child);});
    return total;
}
class CteProducerProof {
public:
    CteProducerProof(d::Connection &connection,const std::vector<NativeSourceFiles> &sources)
        : connection_(connection),sources_(sources) {}
    bool reject(const std::string &reason) {
        if(reason_.empty())reason_=reason;
        return false;
    }
    const std::string &reason() const {return reason_;}
    std::optional<uint64_t> rows(d::LogicalOperator &root) {
        using O=d::LogicalOperatorType;
        if(root.type==O::LOGICAL_GET) {
            const auto definitions=native_fragment_sources(root);
            if(definitions.size()!=1)return {};
            const auto port=definitions[0].port;
            if(counts_.count(port))return counts_.at(port);
            const auto source=std::find_if(sources_.begin(),sources_.end(),[&](const auto &s){return s.source.port==port;});
            if(source==sources_.end())return {};
            if(source->proven_row_upper_bound)return counts_[port]=source->proven_row_upper_bound;
            if(source->source.identity.rfind("native-shared-cte-",0)==0)return {};
            std::vector<std::string> files;for(const auto &file:source->files)files.push_back(file.string());
            for(const auto &uri:source->object_uris) {
                if(uri.rfind("file://",0)!=0)return counts_[port]={};
                files.push_back(uri.substr(7));
            }
            uint64_t count=0;
            try {
                for(const auto &file:files) {
                    // Read actual footers, not supplied optimizer estimates.
                    // Whole-file counts also bound any fixed row-group ranges.
                    auto metadata=connection_.TableFunction("parquet_file_metadata",{d::Value(file)})->Project("num_rows")->Execute();
                    if(metadata->HasError() || metadata->RowCount()!=1)return counts_[port]={};
                    const auto chunk=metadata->FetchRaw();
                    if(!chunk || chunk->size()!=1)return counts_[port]={};
                    const auto n=chunk->GetValue(0,0).GetValue<uint64_t>();
                    if(n>UINT64_MAX-count)return counts_[port]={};
                    count+=n;
                }
            } catch(const std::exception &){return counts_[port]={};}
            return counts_[port]=count;
        }
        if(root.type==O::LOGICAL_EMPTY_RESULT)return 0;
        if(root.type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && root.children.size()==1) {
            if(root.Cast<d::LogicalAggregate>().groups.empty())return 1;
            return rows(*root.children[0]);
        }
        if(root.type==O::LOGICAL_UNION && root.children.size()==2) {
            const auto a=rows(*root.children[0]),b=rows(*root.children[1]);
            if(!a || !b || *a>UINT64_MAX-*b)return {};
            return *a+*b;
        }
        if(root.type==O::LOGICAL_COMPARISON_JOIN && root.children.size()==2) {
            const auto a=rows(*root.children[0]),b=rows(*root.children[1]);
            if(!a || !b)return {};
            const auto type=root.Cast<d::LogicalComparisonJoin>().join_type;
            if(type==d::JoinType::SEMI || type==d::JoinType::ANTI)return a;
            if(type!=d::JoinType::INNER)return {};
            if(*b && *a>UINT64_MAX / *b)return {};
            return *a * *b;
        }
        if(root.children.size()==1 && (root.type==O::LOGICAL_PROJECTION || root.type==O::LOGICAL_FILTER ||
            root.type==O::LOGICAL_ORDER_BY || root.type==O::LOGICAL_DISTINCT))return rows(*root.children[0]);
        return {};
    }
private:
    d::Connection &connection_;
    const std::vector<NativeSourceFiles> &sources_;
    std::map<uint32_t,std::optional<uint64_t>> counts_;
    std::string reason_;
};
bool total_cte_producer(d::LogicalOperator &root,CteProducerProof &proof) {
    // Scalar CanThrow includes function error modes and descendant expressions.
    // Aggregate transition errors need a separate proof, so retain their native
    // region rather than assuming child scalar totality proves SUM/AVG totality.
    if(root.type==d::LogicalOperatorType::LOGICAL_WINDOW || root.HasSideEffects())return proof.reject("window or side effects");
    if(root.type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY) {
        auto &aggregate=root.Cast<d::LogicalAggregate>();
        if(root.children.size()!=1 || !aggregate.grouping_functions.empty() || aggregate.grouping_sets.size()>1)return false;
        const auto bound=proof.rows(*root.children[0]);
        if(!bound || *bound>uint64_t(INT64_MAX))return proof.reject("aggregate input row bound unavailable");
        for(const auto &group:aggregate.groups)if(!total_cte_expression(*group))return false;
        for(const auto &expression:aggregate.expressions) {
            if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_AGGREGATE)return false;
            const auto &call=expression->Cast<d::BoundAggregateExpression>();
            if(call.IsDistinct() || call.GetFilter() || call.GetOrderBys() || call.StateExportMode()!=d::AggregateStateExportMode::NONE)return false;
            const auto name=call.Function().GetName().GetIdentifierName();
            for(const auto &arg:call.GetChildren())if(!total_cte_expression(*arg))return proof.reject("fallible aggregate argument: "+arg->ToString().substr(0,160));
            if(name=="count" || name=="count_star")continue;
            if(name!="sum" || call.GetChildren().size()!=1)return proof.reject("unproved aggregate "+name);
            const auto &input=call.GetChildren()[0]->GetReturnType();const auto &output=call.GetReturnType();
            if(input.id()!=d::LogicalTypeId::DECIMAL || output.id()!=d::LogicalTypeId::DECIMAL ||
                d::DecimalType::GetScale(input)!=d::DecimalType::GetScale(output))return proof.reject("unproved SUM type");
            const auto maximum=cte_decimal_magnitude(*call.GetChildren()[0]);
            if(!maximum)return proof.reject("unproved SUM argument magnitude");
            const auto capacity=decimal_capacity(d::DecimalType::GetWidth(output));
            if(*maximum && *bound>capacity / *maximum)return proof.reject("SUM range may overflow");
        }
        return total_cte_producer(*root.children[0],proof);
    }
    bool total=true;
    d::LogicalOperatorVisitor::EnumerateExpressions(root,[&](d::unique_ptr<d::Expression> *expression) {
        if(!total_cte_expression(**expression))total=proof.reject("fallible CTE expression: "+(*expression)->ToString().substr(0,160));
    });
    for(auto &child:root.children)total=total && total_cte_producer(*child,proof);
    return total;
}
ExecutionPlan distributed_cte_region(d::Connection &connection,NativeLogicalPlan &consumer,
    const std::vector<NativeSourceFiles> &sources,Schema output,uint32_t buckets,d::Binder &binder,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    auto slot=materialized_slot(consumer.root);require(slot,"materialized CTE producer missing");
    auto &candidate=(*slot)->Cast<d::LogicalMaterializedCTE>();
    size_t reference_count=0;
    std::function<void(d::LogicalOperator &)> count=[&](auto &op) {
        if(op.type==d::LogicalOperatorType::LOGICAL_CTE_REF && op.template Cast<d::LogicalCTERef>().cte_index==candidate.table_index)++reference_count;
        for(auto &child:op.children)count(*child);
    };count(*candidate.children[1]);
    CteProducerProof proof(connection,sources);
    if(reference_count==0 || !total_cte_producer(*candidate.children[0],proof) ||
        !exchange_types_supported(candidate.children[0]->types)) {
        auto result=complete_cte_region(connection,consumer,sources,std::move(output),buckets,strategy,join_selector);
        result.strategy_reason+=" / retained demand-sensitive or unproved CTE producer";
        if(!proof.reason().empty())result.strategy_reason+=" / "+proof.reason();
        return result;
    }
    if(reference_count==1 && candidate.correlated_columns.empty()) {
        // A total, once-consumed producer needs neither a shared cache nor a
        // source-copy Stage. Keep its operators in the consumer's native tree.
        const auto index=candidate.table_index;
        auto retained=std::move(*slot);auto &cte=retained->Cast<d::LogicalMaterializedCTE>();
        auto producer=std::move(cte.children[0]);*slot=std::move(cte.children[1]);
        d::ColumnBindingReplacer replacer;
        std::function<void(d::unique_ptr<d::LogicalOperator> &)> fuse=[&](auto &op) {
            if(op->type==d::LogicalOperatorType::LOGICAL_CTE_REF && op->template Cast<d::LogicalCTERef>().cte_index==index) {
                const auto &ref=op->template Cast<d::LogicalCTERef>();
                require(!ref.is_recurring && !ref.correlated_columns,"single-reference correlated CTE unsupported");
                require(producer && op->types==producer->types,"single-reference CTE signature");
                const auto old=op->GetColumnBindings();op=std::move(producer);
                replacer.AddReplacements(old,op->GetColumnBindings());return;
            }
            for(auto &child:op->children)fuse(child);
        };
        connection.context->RunFunctionInTransaction([&] {
            fuse(consumer.root);replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection.context,consumer.root);
        });
        require(!producer,"single-reference CTE consumer missing");
        auto result=lower_native_query(connection,consumer,sources,std::move(output),buckets,strategy,join_selector);
        result.strategy_reason+=" / total single-reference CTE fused";return result;
    }
    auto retained=std::move(*slot);auto &cte=retained->Cast<d::LogicalMaterializedCTE>();
    require(cte.children.size()==2 && cte.correlated_columns.empty(),"correlated materialized CTE unsupported");
    const auto cte_index=cte.table_index;
    const auto producer_rows=proof.rows(*cte.children[0]);
    NativeLogicalPlan producer;producer.root=std::move(cte.children[0]);producer.types=producer.root->types;
    const auto schema=native_intermediate_schema(producer.types);
    for(const auto &field:schema)producer.names.emplace_back(field.name);
    connection.context->RunFunctionInTransaction([&] {
        const auto bindings=producer.root->GetColumnBindings();d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(
            d::Identifier(schema[i].name),producer.types[i],bindings[i]));
        auto project=d::make_uniq<d::LogicalProjection>(binder.GenerateTableIndex(),std::move(fields));
        project->children.push_back(std::move(producer.root));project->ResolveOperatorTypes();producer.root=std::move(project);
    });
    std::map<uint32_t,NativeSourceFiles> available;std::set<uint32_t> ports;
    for(const auto &source:sources){available.emplace(source.source.port,source);ports.insert(source.source.port);}
    std::vector<NativeSourceFiles> producer_sources;
    for(const auto &definition:native_fragment_sources(*producer.root))producer_sources.push_back(available.at(definition.port));
    auto *producer_root=producer.root.get();
    while(producer_root->children.size()==1 && (producer_root->type==d::LogicalOperatorType::LOGICAL_PROJECTION ||
        producer_root->type==d::LogicalOperatorType::LOGICAL_FILTER))producer_root=producer_root->children[0].get();
    auto producer_plan=producer_root->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY?
        lower_native_aggregate(connection,producer,producer_sources,schema,buckets,strategy,join_selector):
        lower_native_query(connection,producer,producer_sources,schema,buckets,strategy,join_selector);
    *slot=std::move(cte.children[1]);
    std::set<std::string> references;
    std::map<uint64_t,d::unique_ptr<d::QueryNode>> queries;
    // Connection registration and Relation construction take the context lock.
    // Prepare all proxies before entering the transaction used by Binder.
    std::function<void(d::LogicalOperator &)> prepare=[&](auto &op) {
        if(op.type!=d::LogicalOperatorType::LOGICAL_CTE_REF || op.template Cast<d::LogicalCTERef>().cte_index!=cte_index) {
            for(auto &child:op.children)prepare(*child);return;
        }
        const auto &ref=op.template Cast<d::LogicalCTERef>();
        require(!ref.is_recurring && !ref.correlated_columns && op.types==producer.types,"materialized CTE reference signature");
        uint32_t port=1;while(port<=128 && ports.count(port))++port;
        require(port<=128,"no free shared CTE reference port");ports.insert(port);
        NativeTaskSource input{port,"native-shared-cte-"+std::to_string(cte_index.index)+"-ref-"+std::to_string(ref.table_index.index),schema};
        references.insert(input.identity);
        NativeSourceFiles shared{input,{}};shared.proven_row_upper_bound=producer_rows;
        available.emplace(port,std::move(shared));
        register_native_fragment_source(connection,native_source_definition(input));
        require(queries.emplace(ref.table_index.index,connection.TableFunction(native_source_function(port))->GetQueryNode()).second,
            "duplicate materialized CTE reference binding");
    };prepare(*consumer.root);
    d::ColumnBindingReplacer replacer;
    std::function<void(d::unique_ptr<d::LogicalOperator> &)> replace=[&](auto &op) {
        if(op->type!=d::LogicalOperatorType::LOGICAL_CTE_REF || op->template Cast<d::LogicalCTERef>().cte_index!=cte_index) {
            for(auto &child:op->children)replace(child);return;
        }
        const auto bindings=op->GetColumnBindings();const auto table_index=op->template Cast<d::LogicalCTERef>().table_index.index;
        auto child_binder=d::Binder::CreateBinder(*connection.context,&binder);
        op=std::move(child_binder->Bind(*queries.at(table_index)).plan);op->ResolveOperatorTypes();
        replacer.AddReplacements(bindings,op->GetColumnBindings());
    };
    connection.context->RunFunctionInTransaction([&] {
        replace(consumer.root);replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    require(!references.empty(),"materialized CTE has no retained consumer");
    std::vector<NativeSourceFiles> body_sources;
    for(const auto &definition:native_fragment_sources(*consumer.root))body_sources.push_back(available.at(definition.port));
    auto body_plan=lower_native_query(connection,consumer,body_sources,std::move(output),buckets,strategy,join_selector);
    ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
    const auto parent_id=append_stages(result,std::move(producer_plan));
    result.result_stage=append_stages(result,std::move(body_plan));
    auto &parent=*std::find_if(result.stages.begin(),result.stages.end(),[&](const auto &stage){return stage.id==parent_id;});
    using TaskMapping=std::map<uint32_t,std::vector<uint32_t>>;
    std::map<uint32_t,TaskMapping> expanded;
    for(auto &stage:result.stages) {
        if(stage.id==parent_id)continue;
        std::optional<uint32_t> port;
        for(const auto &source:stage.native_fragment->sources)if(references.count(source.identity))port=source.port;
        if(!port)continue;
        const bool source_stage=std::any_of(stage.tasks.begin(),stage.tasks.end(),[&](const auto &task) {
            return std::any_of(task.input_ports.begin(),task.input_ports.end(),[&](const auto &input) {
                return input.port==*port && input.kind==PartitionReadKind::Source;
            });
        });
        if(!source_stage)continue;
        require(stage.tasks.size()==1 && stage.tasks[0].input_ports.size()==1,"shared CTE placeholder source domain");
        const auto original=stage.tasks[0];stage.tasks.clear();
        if(stage.native_fragment->partitioning.scope==NativePartitionScope::RowLocal) {
            for(const auto &producer_task:parent.tasks) {
                auto task=original;task.id=static_cast<uint32_t>(stage.tasks.size());task.inputs.clear();
                PlanInput block;block.producer=ProducerPartition{parent_id,producer_task.id,0,0};task.inputs.push_back(block);
                task.input_ports={{*port,{0},PartitionReadKind::Narrow,0}};stage.tasks.push_back(std::move(task));
            }
            for(const auto &task:stage.tasks)expanded[stage.id][original.id].push_back(task.id);
        } else {
            auto edge=std::find_if(parent.exchanges.begin(),parent.exchanges.end(),[](const auto &edge){return edge.port==0 && edge.kind==ExchangeKind::Gather;});
            uint32_t exchange_id;
            if(edge==parent.exchanges.end()){exchange_id=next_edge(result);parent.exchanges.push_back({exchange_id,0,ExchangeKind::Gather,1,0});}
            else exchange_id=edge->id;
            auto task=original;task.id=0;task.inputs.clear();PlanInputPort input;input.port=*port;input.kind=PartitionReadKind::Gather;input.exchange=exchange_id;
            for(const auto &producer_task:parent.tasks) {
                input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                PlanInput block;block.producer=ProducerPartition{parent_id,producer_task.id,0,0};task.inputs.push_back(block);
            }
            task.input_ports={input};stage.tasks.push_back(std::move(task));
        }
    }
    // Placeholder source partitions were expanded after recursive lowering.
    // Propagate their partition identities through every downstream edge. Hash
    // and Gather consumers need all new blocks; Narrow continuations retain
    // one task per original parent partition, including through UNION chains.
    for(auto &stage:result.stages) {
        if(expanded.count(stage.id))continue;
        bool affected=false;
        for(const auto &task:stage.tasks)for(const auto &input:task.inputs)
            affected=affected || (input.producer && expanded.count(input.producer->stage_id));
        if(!affected)continue;
        std::vector<PlanTask> tasks;TaskMapping mapping;
        for(const auto &original:stage.tasks) {
            std::vector<PlanTask> variants{original};
            for(const auto &port:original.input_ports)if(port.kind==PartitionReadKind::Narrow) {
                require(port.inputs.size()==1,"shared CTE Narrow continuation requires one parent partition");
                const auto index=port.inputs[0];const auto &block=original.inputs.at(index);
                if(!block.producer || !expanded.count(block.producer->stage_id))continue;
                const auto &ids=expanded.at(block.producer->stage_id).at(block.producer->task_id);
                std::vector<PlanTask> next;
                for(const auto &task:variants)for(const auto id:ids) {
                    auto copy=task;copy.inputs[index].producer->task_id=id;next.push_back(std::move(copy));
                }
                variants=std::move(next);
            }
            for(auto &task:variants) {
                const auto old_inputs=task.inputs;task.inputs.clear();
                for(auto &port:task.input_ports) {
                    const auto indexes=port.inputs;port.inputs.clear();
                    for(const auto index:indexes) {
                        const auto &block=old_inputs.at(index);
                        if(port.kind!=PartitionReadKind::Narrow && block.producer && expanded.count(block.producer->stage_id)) {
                            for(const auto id:expanded.at(block.producer->stage_id).at(block.producer->task_id)) {
                                auto copy=block;copy.producer->task_id=id;port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                                task.inputs.push_back(std::move(copy));
                            }
                        } else {port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));task.inputs.push_back(block);}
                    }
                }
                task.id=static_cast<uint32_t>(tasks.size());mapping[original.id].push_back(task.id);tasks.push_back(std::move(task));
            }
        }
        stage.tasks=std::move(tasks);expanded.emplace(stage.id,std::move(mapping));
    }
    result.strategy_reason="native shared MATERIALIZED CTE producer / reusable selected partitions / distributed consumers";
    validate_plan(result);return result;
}
} // namespace
ExecutionPlan lower_native_query(d::Connection &owner, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    require(plan.root && buckets && buckets <= 4096, "missing graph/invalid buckets");
    require(strategy==JoinStrategy::Auto || strategy==JoinStrategy::Shuffle || strategy==JoinStrategy::BroadcastRight,"unknown native Join strategy");
    // Verify the caller's fixed source contracts against actual graph proxies before cutting.
    const auto actual_sources = native_fragment_sources(*plan.root);
    require(actual_sources.size() == sources.size(), "source coverage mismatch");
    std::map<uint32_t, const NativeSourceFiles *> by_port;
    for (const auto &input : sources) {
        validate_schema(input.source.schema);
        require(input.files.empty() || input.object_uris.empty(),"mixed native file/object source");
        require(by_port.emplace(input.source.port, &input).second, "duplicate source port");
    }
    for (const auto &source : actual_sources) {
        const auto found = by_port.find(source.port);
        require(found != by_port.end(), "missing source port");
        const auto definition = native_source_definition(found->second->source);
        require(source.identity == definition.identity && source.names == definition.names && source.types == definition.types,
            "source identity/schema mismatch");
    }
    // Use private source state so repeated compilations do not retain Exchange contracts
    // in the caller's connection. Catalog functions themselves are immutable by port.
    d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
    for (const auto &source : actual_sources) register_native_fragment_source(connection, source);
    NativeLogicalPlan consumer;
    consumer.names = plan.names; consumer.types = plan.types;
    d::shared_ptr<d::Binder> binder;
    connection.context->RunFunctionInTransaction([&] {
        // Seed the native Binder above all table indexes; keep the caller's graph immutable.
        auto copy = plan.root->Copy(*connection.context);
        binder = d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(std::move(copy));
        auto bound = binder->Bind(static_cast<d::SQLStatement &>(statement));
        consumer.root = std::move(bound.plan);
        consumer.root->ResolveOperatorTypes();
    });
    // Both set branches must share one complete row equivalence/bag domain.
    // Keep any enclosing CTE/Join/window region closed instead of treating this
    // as UNION ALL concatenation or a single-input DISTINCT bucket.
    if(native_generator_graph(*consumer.root))return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
        "native streaming generator region / complete Gather / closed input domain",strategy,join_selector);
    if(native_subquery_graph(*consumer.root))return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
        "native subquery region / complete Gather / closed Mark Single Delim domain",strategy,join_selector);
    if(native_values_graph(*consumer.root))return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
        "native VALUES region / complete Gather / source-dependent cell domain",strategy,join_selector);
    if(contains_set_operations(*consumer.root))return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
        "native INTERSECT/EXCEPT region / complete Gather / native bag and NULL equality",strategy,join_selector);
    if(retained_cte(*consumer.root))return distributed_cte_region(connection,consumer,sources,std::move(output_schema),buckets,*binder,strategy,join_selector);
    connection.context->RunFunctionInTransaction([&]{materialize_join_key(connection,consumer,*binder,buckets);});
    // Memoize only this immutable copied node. Recursive copies may inspect
    // again; selectors are pure facts-to-decision functions.
    std::map<const d::LogicalOperator *,std::optional<NativeJoinDecision>> choices;
    const auto choose=[&](d::LogicalOperator &node)->std::optional<NativeJoinDecision>{
        auto *key=&node;
        while((key->type==d::LogicalOperatorType::LOGICAL_PROJECTION || key->type==d::LogicalOperatorType::LOGICAL_FILTER) && key->children.size()==1)key=key->children[0].get();
        const auto found=choices.find(key);if(found!=choices.end())return found->second;
        auto decision=auto_broadcast_candidate(*key,sources,buckets,join_selector);choices.emplace(key,decision);return decision;
    };
    auto *global=consumer.root.get();
    auto *global_slot=&consumer.root;
    using Global=d::LogicalOperatorType;
    bool partial_prefix=false,filter_prefix=false;
    while((global->type==Global::LOGICAL_PROJECTION || global->type==Global::LOGICAL_FILTER || native_partial_aggregate(*global)) && global->children.size()==1) {
        partial_prefix=partial_prefix || native_partial_aggregate(*global);
        filter_prefix=filter_prefix || global->type==Global::LOGICAL_FILTER;
        global_slot=&global->children[0];global=global_slot->get();
    }
    if(global->type==Global::LOGICAL_WINDOW && split_window_groups(connection,consumer,*global_slot,*binder))
        return lower_native_query(connection,consumer,sources,std::move(output_schema),buckets,strategy,join_selector);
    if(global->type==Global::LOGICAL_UNION && !global->Cast<d::LogicalSetOperation>().setop_all) {
        d::vector<d::unique_ptr<d::Expression>> targets;
        const auto bindings=global->GetColumnBindings();
        for(size_t i=0;i<bindings.size();++i)targets.push_back(d::make_uniq<d::BoundColumnRefExpression>(global->types[i],bindings[i]));
        global->Cast<d::LogicalSetOperation>().setop_all=true;
        auto distinct=d::make_uniq<d::LogicalDistinct>(std::move(targets),d::DistinctType::DISTINCT);
        distinct->children.push_back(std::move(*global_slot));distinct->ResolveOperatorTypes();*global_slot=std::move(distinct);global=global_slot->get();
    }
    if(global->type==Global::LOGICAL_AGGREGATE_AND_GROUP_BY && !native_partial_aggregate(*global) &&
        (strategy==JoinStrategy::BroadcastRight || (strategy==JoinStrategy::Auto && choose(*global->children[0])) || !native_partitioned_group_key(*global,buckets)))
        return lower_native_aggregate(connection,consumer,sources,std::move(output_schema),buckets,strategy,join_selector);
    if((global->type==Global::LOGICAL_ORDER_BY || global->type==Global::LOGICAL_TOP_N || global->type==Global::LOGICAL_LIMIT) &&
        !filter_prefix && !partial_prefix)
    {
        auto result=lower_native_order(connection,consumer,sources,std::move(output_schema),buckets,false,strategy,join_selector);
        complete_nested_order(connection,result);return result;
    }
    if(global->type==Global::LOGICAL_UNION && !partial_prefix) {
        if(!exchange_types_supported(global->types))
            return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
                "native UNION region / complete Gather / internal types retained until public projection",strategy,join_selector);
        ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
        const auto old_bindings=global->GetColumnBindings();const auto schema=native_intermediate_schema(global->types);
        std::vector<uint32_t> parents;
        for(auto &child:global->children) {
            NativeLogicalPlan producer;producer.types=child->types;producer.root=std::move(child);
            const auto bindings=producer.root->GetColumnBindings();
            for(const auto &field:schema)producer.names.emplace_back(field.name);
            connection.context->RunFunctionInTransaction([&] {
                d::vector<d::unique_ptr<d::Expression>> fields;
                for(size_t i=0;i<bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                    d::Identifier(schema[i].name),producer.types[i],bindings[i]));
                auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
                projection->children.push_back(std::move(producer.root));projection->ResolveOperatorTypes();producer.root=std::move(projection);
            });
            std::vector<NativeSourceFiles> active;
            for(const auto &definition:native_fragment_sources(*producer.root))active.push_back(*by_port.at(definition.port));
            parents.push_back(append_stages(result,lower_native_query(connection,producer,active,schema,buckets,strategy,join_selector)));
        }
        uint32_t port=1;while(port<=128 && by_port.count(port))++port;
        require(port<=128,"no free UNION ALL input port");
        NativeTaskSource input{port,"native-union-all-input",schema};
        register_native_fragment_source(connection,native_source_definition(input));
        auto query=connection.TableFunction(native_source_function(port))->GetQueryNode();
        connection.context->RunFunctionInTransaction([&] {
            auto child_binder=d::Binder::CreateBinder(*connection.context,binder.get());
            *global_slot=std::move(child_binder->Bind(*query).plan);(*global_slot)->ResolveOperatorTypes();
            d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,(*global_slot)->GetColumnBindings());
            replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();d::Planner::VerifyPlan(*connection.context,consumer.root);
        });
        PlanStage final;final.id=result.stages.back().id+1;
        final.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),{input},std::move(output_schema));
        require(final.native_fragment->partitioning.scope==NativePartitionScope::RowLocal,"UNION ALL requires row-local continuation");
        for(size_t branch=0;branch<parents.size();++branch) {
            const auto &parent=*std::find_if(result.stages.begin(),result.stages.end(),[&](const auto &stage){return stage.id==parents[branch];});
            for(const auto &producer:parent.tasks) {
                PlanTask task;task.id=static_cast<uint32_t>(final.tasks.size());
                PlanInput block;block.producer=ProducerPartition{parent.id,producer.id,0,0};task.inputs.push_back(block);
                task.input_ports={{port,{0},PartitionReadKind::Narrow,0}};task.input_ports[0].read_group=static_cast<uint32_t>(branch+1);
                task.output_ports={{0,OutputLayout::Single,1,0,0}};final.tasks.push_back(std::move(task));
            }
        }
        result.result_stage=final.id;result.stages.push_back(std::move(final));
        result.strategy_reason="native UNION ALL / narrow branch partitions / no Gather";
        validate_plan(result);return result;
    }
    const bool global_unary=global->children.size()==1 && (global->type==Global::LOGICAL_WINDOW || global->type==Global::LOGICAL_DISTINCT ||
        global->type==Global::LOGICAL_ORDER_BY || global->type==Global::LOGICAL_TOP_N || global->type==Global::LOGICAL_LIMIT);
    if(global->type==Global::LOGICAL_UNION || global_unary) {
        for(const auto &child:global->children)if(!exchange_types_supported(child->types))
            return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
                "native composition region / complete Gather / internal types retained until public projection",strategy,join_selector);
        ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
        PlanTask task;task.id=0;std::vector<NativeTaskSource> inputs;
        std::set<uint32_t> ports;for(const auto &source:sources)ports.insert(source.source.port);
        d::ColumnBindingReplacer replacer;
        for(size_t side=0;side<global->children.size();++side) {
            auto &child=global->children[side];const auto bindings=child->GetColumnBindings();
            NativeLogicalPlan producer;producer.types=child->types;const auto schema=native_intermediate_schema(producer.types);
            for(const auto &field:schema)producer.names.emplace_back(field.name);
            producer.root=std::move(child);
            connection.context->RunFunctionInTransaction([&] {
                d::vector<d::unique_ptr<d::Expression>> fields;
                for(size_t i=0;i<bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                    d::Identifier(schema[i].name),producer.types[i],bindings[i]));
                auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
                projection->children.push_back(std::move(producer.root));projection->ResolveOperatorTypes();producer.root=std::move(projection);
            });
            std::vector<NativeSourceFiles> active;
            for(const auto &definition:native_fragment_sources(*producer.root))active.push_back(*by_port.at(definition.port));
            auto lowered=lower_native_query(connection,producer,active,schema,buckets,strategy,join_selector);
            const auto parent=append_stages(result,std::move(lowered));
            uint32_t port=1;while(port<=128 && ports.count(port))++port;
            require(port<=128,"no free composition Exchange port");ports.insert(port);
            NativeTaskSource input{port,"native-composition-"+std::to_string(side+1),schema};
            register_native_fragment_source(connection,native_source_definition(input));
            auto query=connection.TableFunction(native_source_function(port))->GetQueryNode();
            connection.context->RunFunctionInTransaction([&] {
                auto child_binder=d::Binder::CreateBinder(*connection.context,binder.get());
                child=std::move(child_binder->Bind(*query).plan);child->ResolveOperatorTypes();
                replacer.AddReplacements(bindings,child->GetColumnBindings());
            });
            gather_input(result,task,parent,port);inputs.push_back(std::move(input));
        }
        connection.context->RunFunctionInTransaction([&] {
            replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();d::Planner::VerifyPlan(*connection.context,consumer.root);
        });
        PlanStage final;final.id=result.stages.back().id+1;
        final.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),std::move(inputs),std::move(output_schema));
        const auto &contract=final.native_fragment->partitioning;
        if((contract.scope==NativePartitionScope::HashDistinct || contract.scope==NativePartitionScope::HashWindow) && !partial_prefix) {
            require(task.input_ports.size()==1 && contract.keys.size()==1,"distributed keyed unary input contract");
            auto &input=task.input_ports[0];const auto edge_id=input.exchange;
            auto &parent=*std::find_if(result.stages.begin(),result.stages.end(),[&](const auto &stage){return stage.id==task.inputs[0].producer->stage_id;});
            auto &edge=*std::find_if(parent.exchanges.begin(),parent.exchanges.end(),[&](const auto &edge){return edge.id==edge_id;});
            edge.kind=ExchangeKind::Hash;edge.buckets=buckets;edge.key_field=contract.keys[0].field;
            for(auto &producer:parent.tasks)producer.output_ports={{0,OutputLayout::Hash,buckets,0,edge.key_field}};
            input.kind=PartitionReadKind::Shuffle;
            for(uint32_t bucket=0;bucket<buckets;++bucket) {
                auto partition=task;partition.id=bucket;
                for(auto &block:partition.inputs)block.producer->partition=bucket;
                partition.output_ports={{0,OutputLayout::Single,1,0,0}};final.tasks.push_back(std::move(partition));
            }
        } else {
            require(contract.scope==NativePartitionScope::Single,"composition requires complete domain");
            task.output_ports={{0,OutputLayout::Single,1,0,0}};final.tasks.push_back(std::move(task));
        }
        result.result_stage=final.id;result.stages.push_back(std::move(final));
        const auto scope=result.stages.back().native_fragment->partitioning.scope;
        result.strategy_reason=scope==NativePartitionScope::HashWindow?
            "native Window / partition-key Hash Exchange / complete window partitions":
            result.stages.back().native_fragment->window?
            "native Window / complete Gather / global or unproved window partitions":
            scope==NativePartitionScope::HashDistinct?
            "native DISTINCT / chosen full-tuple key Hash Exchange / bucket-local complete tuple deduplication":
            "native query composition / distributed children / complete Gather fallback";
        validate_plan(result);return result;
    }
    if (actual_sources.empty()) {
        PlanStage stage; stage.id = 1;
        stage.native_fragment = native_task_fragment(serialize_native_fragment(connection, consumer), {}, std::move(output_schema));
        PlanTask task; task.id = 0; task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        stage.tasks.push_back(std::move(task));
        ExecutionPlan result; result.partition_count = buckets; result.partition_rule = PartitionRule::DuckDBHash;
        result.result_stage = 1; result.stages.push_back(std::move(stage));
        result.strategy_reason = "native source-free Join child / complete result";
        validate_plan(result); return result;
    }
    if (actual_sources.size() == 1 && !partition_local(*consumer.root) && null_extension_pipeline(*consumer.root)) {
        const auto &input = *by_port.at(actual_sources[0].port);
        PlanStage stage; stage.id = 1;
        stage.native_fragment = native_task_fragment(serialize_native_fragment(connection, consumer), {input.source}, std::move(output_schema));
        PlanTask task; task.id = 0; PlanInputPort port;
        port.port = input.source.port; port.kind = PartitionReadKind::Source;
        const auto groups=native_source_partition_groups(input);
        for(const auto &group:groups)for(const auto &block:group){
            require(task.inputs.size()<10000,"complete-source child input limit");
            port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));task.inputs.push_back(block);
        }
        task.input_ports.push_back(std::move(port)); task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        stage.tasks.push_back(std::move(task));
        ExecutionPlan result; result.partition_count = buckets; result.partition_rule = PartitionRule::DuckDBHash;
        result.result_stage = 1; result.stages.push_back(std::move(stage));
        result.strategy_reason = "native optimized outer Join child / complete-source single Task";
        validate_plan(result); return result;
    }
    if (actual_sources.size() == 1 && partition_local(*consumer.root)) {
        auto fragment = native_task_fragment(serialize_native_fragment(connection, consumer),
            {by_port.at(actual_sources[0].port)->source}, std::move(output_schema));
        // Only an explicitly exported partial aggregate may execute independently
        // over source partitions. A complete aggregate still needs its Exchange.
        require(fragment.partitioning.scope == NativePartitionScope::RowLocal ||
            (fragment.partitioning.scope == NativePartitionScope::PartialAggregate && fragment.partitioning.keys.empty()),
            "requires a row-local or partial aggregate single-source pipeline");
        const auto &input = *by_port.at(actual_sources[0].port);
        const auto groups=native_source_partition_groups(input);
        require(groups.size()<=10000,"single-source task count limit");
        PlanStage stage;stage.id=1;stage.native_fragment=std::move(fragment);
        for(uint32_t i=0;i<groups.size();++i){
            PlanTask task;task.id=i;task.inputs=groups[i];PlanInputPort port;port.port=input.source.port;port.kind=PartitionReadKind::Source;
            for(uint32_t index=0;index<task.inputs.size();++index)port.inputs.push_back(index);
            task.input_ports.push_back(std::move(port));task.output_ports={{0,OutputLayout::Single,1,0,0}};
            stage.tasks.push_back(std::move(task));
        }
        ExecutionPlan result;
        result.partition_count = buckets; result.partition_rule = PartitionRule::DuckDBHash;
        result.result_stage = 1; result.stages.push_back(std::move(stage));
        result.strategy_reason = "native single-source row-local pipeline";
        validate_plan(result); return result;
    }
    // An impossible outer match can retain an arbitrary distributed subtree
    // crossed with a source-free NULL row. Materialize that live subtree first,
    // then run the original wrapper once over its complete gathered output.
    auto *extension = consumer.root.get();
    using O = d::LogicalOperatorType;
    while ((extension->type == O::LOGICAL_FILTER || extension->type == O::LOGICAL_PROJECTION || native_partial_aggregate(*extension)) && extension->children.size() == 1)
        extension = extension->children[0].get();
    if (extension->type == O::LOGICAL_CROSS_PRODUCT && extension->children.size() == 2 &&
        (native_fragment_sources(*extension->children[0]).empty() || native_fragment_sources(*extension->children[1]).empty())) {
        const size_t live = native_fragment_sources(*extension->children[0]).empty() ? 1 : 0;
        auto &child = extension->children[live];
        if(!exchange_types_supported(child->types))
            return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
                "native outer extension region / complete Gather / internal types retained until public projection",strategy,join_selector);
        const auto old_bindings = child->GetColumnBindings();
        NativeLogicalPlan producer; producer.types = child->types;
        const auto schema = native_intermediate_schema(producer.types);
        for (const auto &field : schema) producer.names.emplace_back(field.name);
        producer.root = std::move(child);
        connection.context->RunFunctionInTransaction([&] {
            d::vector<d::unique_ptr<d::Expression>> fields;
            for (size_t i = 0; i < old_bindings.size(); ++i) fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                d::Identifier(schema[i].name), producer.types[i], old_bindings[i]));
            auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(fields));
            projection->children.push_back(std::move(producer.root)); projection->ResolveOperatorTypes();
            producer.root = std::move(projection);
        });
        auto result = lower_native_query(connection, producer, sources, schema, buckets,strategy,join_selector);
        uint32_t port = 1; while (port <= 128 && by_port.count(port)) ++port;
        require(port <= 128, "no free outer extension input port");
        NativeTaskSource exchange{port, "native-outer-extension-input", schema};
        register_native_fragment_source(connection, native_source_definition(exchange));
        auto query = connection.TableFunction(native_source_function(port))->GetQueryNode();
        connection.context->RunFunctionInTransaction([&] {
            auto child_binder = d::Binder::CreateBinder(*connection.context, binder.get());
            child = std::move(child_binder->Bind(*query).plan); child->ResolveOperatorTypes();
            d::ColumnBindingReplacer replacer; replacer.AddReplacements(old_bindings, child->GetColumnBindings());
            replacer.VisitOperator(*consumer.root); consumer.root->ResolveOperatorTypes();
            d::Planner::VerifyPlan(*connection.context, consumer.root);
        });
        uint32_t exchange_id = 1;
        for (const auto &stage : result.stages) for (const auto &edge : stage.exchanges)
            exchange_id = std::max(exchange_id, edge.id + 1);
        auto &parent = result.stages.back(); const auto parent_id = parent.id;
        parent.exchanges.push_back({exchange_id, 0, ExchangeKind::Gather, 1, 0});
        PlanStage final; final.id = parent_id + 1;
        final.native_fragment = native_task_fragment(serialize_native_fragment(connection, consumer), {exchange}, std::move(output_schema));
        PlanTask task; task.id = 0; PlanInputPort input;
        input.port = port; input.kind = PartitionReadKind::Gather; input.exchange = exchange_id;
        for (const auto &producer_task : parent.tasks) {
            input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
            PlanInput block; block.producer = ProducerPartition{parent_id, producer_task.id, 0, 0};
            task.inputs.push_back(std::move(block));
        }
        task.input_ports.push_back(std::move(input)); task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        final.tasks.push_back(std::move(task)); result.result_stage = final.id; result.stages.push_back(std::move(final));
        result.strategy_reason += " / optimized outer NULL extension / complete Gather";
        validate_plan(result); return result;
    }
    auto *join = consumer.root.get();
    while ((join->type == O::LOGICAL_FILTER || join->type == O::LOGICAL_PROJECTION || native_partial_aggregate(*join) ||
        (join->type == O::LOGICAL_AGGREGATE_AND_GROUP_BY && native_partitioned_group_key(*join, buckets).has_value())) && join->children.size() == 1)
        join = join->children[0].get();
    const bool binary_join=join->children.size()==2 && (join->type==O::LOGICAL_COMPARISON_JOIN ||
        join->type==O::LOGICAL_ANY_JOIN || join->type==O::LOGICAL_CROSS_PRODUCT);
    require(binary_join,"requires one supported Join with row-local consumers");
    const auto requirements = native_distribution_requirements(*join, buckets,true).front();
    if(join->type!=O::LOGICAL_COMPARISON_JOIN || requirements.children.size()!=2 ||
        requirements.children[0].kind!=NativeDistributionKind::Hash || requirements.children[1].kind!=NativeDistributionKind::Hash) {
        // Without a proved shared Hash domain, execute the original closed region
        // once over every row from each fixed source. Never run unmatched outer
        // rows independently per file or treat one producer as the complete side.
        return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
            "native complete Join region / complete Gather / unsupported Hash domain",strategy,join_selector);
    }

    auto &comparison_join=join->Cast<d::LogicalComparisonJoin>();
    bool broadcast=false;std::string selection_reason;
    const bool legal_build=comparison_join.join_type==d::JoinType::INNER || comparison_join.join_type==d::JoinType::LEFT || comparison_join.join_type==d::JoinType::SEMI || comparison_join.join_type==d::JoinType::ANTI;
    if(strategy==JoinStrategy::BroadcastRight)broadcast=legal_build && !partial_prefix;
    if(strategy==JoinStrategy::Auto && !partial_prefix)if(auto decision=choose(*join)){
        const auto left=native_fragment_sources(*join->children[0]);
        if(decision->build_port==left[0].port)connection.context->RunFunctionInTransaction([&]{flip_join_preserving_output(connection,consumer,comparison_join,*binder);});
        broadcast=true;selection_reason=decision->reason;
    }
    const auto old_requirements=native_distribution_requirements(*join,buckets).front();
    if(partial_prefix && old_requirements.children[0].kind!=NativeDistributionKind::Hash)
        return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,"native broad-key partial aggregate / complete Gather until separate Join boundary",strategy,join_selector);

    // Preflight both sides before moving either child: a later failure must
    // retain a complete graph, including its final public projection.
    for(const auto &child:join->children)if(!exchange_types_supported(child->types))
        return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
            "native Join region / complete Gather / internal types retained until public projection",strategy,join_selector);

    ExecutionPlan producers[2];
    std::vector<NativeTaskSource> exchanges;
    std::set<uint32_t> used;
    for (const auto &source : actual_sources) used.insert(source.port);
    d::ColumnBindingReplacer replacer;
    for (size_t side = 0; side < 2; ++side) {
        auto &child = join->children[side];
        const auto definitions = native_fragment_sources(*child);
        std::vector<NativeSourceFiles> inputs;
        for (const auto &definition : definitions) inputs.push_back(*by_port.at(definition.port));
        const auto old_bindings = child->GetColumnBindings();
        auto schema = native_intermediate_schema(child->types);
        uint32_t port = 1;
        while (port <= 128 && used.count(port)) ++port;
        require(port <= 128, "no free Exchange port"); used.insert(port);
        NativeTaskSource exchange{port, "native-exchange-" + std::to_string(side + 1), schema};
        auto definition = native_source_definition(exchange);
        register_native_fragment_source(connection, definition);
        auto query = connection.TableFunction(native_source_function(port))->GetQueryNode();
        NativeLogicalPlan producer;
        producer.types = child->types;
        for (const auto &field : schema) producer.names.emplace_back(field.name);
        producer.root = std::move(child);
        connection.context->RunFunctionInTransaction([&] {
            // A subtree is becoming a query root: pin its output bindings/order explicitly.
            // Worker-local optimization must not widen a Filter/Get root's visible columns.
            d::vector<d::unique_ptr<d::Expression>> expressions;
            for (size_t i = 0; i < old_bindings.size(); ++i)
                expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
                    d::Identifier(schema[i].name), producer.types[i], old_bindings[i]));
            auto projection = d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(), std::move(expressions));
            projection->children.push_back(std::move(producer.root));
            projection->ResolveOperatorTypes();
            producer.root = std::move(projection);
        });
        producers[side] = lower_native_query(connection, producer, inputs, schema, buckets,strategy,join_selector);
        connection.context->RunFunctionInTransaction([&] {
            auto child_binder = d::Binder::CreateBinder(*connection.context, binder.get());
            auto bound = child_binder->Bind(*query);
            child = std::move(bound.plan);
            child->ResolveOperatorTypes();
            require(child->types == producer.types, "Exchange proxy type mismatch");
            replacer.AddReplacements(old_bindings, child->GetColumnBindings());
        });
        exchanges.push_back(std::move(exchange));
    }
    connection.context->RunFunctionInTransaction([&] {
        replacer.VisitOperator(*consumer.root);
        consumer.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context, consumer.root);
    });
    auto serialized=broadcast?serialize_native_broadcast_fragment(connection,consumer,{exchanges[1].port,exchanges[0].port}):serialize_native_fragment(connection,consumer);
    auto fragment=native_task_fragment(serialized,std::move(exchanges),std::move(output_schema));
    if(broadcast){
        ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
        const auto probe_id=append_stages(result,std::move(producers[0]));
        const auto build_id=append_stages(result,std::move(producers[1]));
        auto &build=*std::find_if(result.stages.begin(),result.stages.end(),[&](const auto &stage){return stage.id==build_id;});
        uint32_t edge=1;for(const auto &stage:result.stages)for(const auto &exchange:stage.exchanges)edge=std::max(edge,exchange.id+1);
        build.exchanges.push_back({edge,0,ExchangeKind::Broadcast,1,0});
        for(auto &task:build.tasks)task.output_ports={{0,OutputLayout::Single,1,0,0}};
        const auto &probe=*std::find_if(result.stages.begin(),result.stages.end(),[&](const auto &stage){return stage.id==probe_id;});
        PlanStage final;final.id=result.stages.back().id+1;final.native_fragment=std::move(fragment);
        for(const auto &streamed:probe.tasks){
            PlanTask task;task.id=final.tasks.size();PlanInputPort left;left.port=final.native_fragment->partitioning.broadcast->probe_port;left.kind=PartitionReadKind::Narrow;
            PlanInput input;input.producer=ProducerPartition{probe_id,streamed.id,0,0};left.inputs.push_back(0);task.inputs.push_back(std::move(input));task.input_ports.push_back(std::move(left));
            PlanInputPort right;right.port=final.native_fragment->partitioning.broadcast->build_port;right.kind=PartitionReadKind::Broadcast;right.exchange=edge;
            for(const auto &materialized:build.tasks){PlanInput block;block.producer=ProducerPartition{build_id,materialized.id,0,0};right.inputs.push_back(task.inputs.size());task.inputs.push_back(std::move(block));}
            task.input_ports.push_back(std::move(right));task.output_ports={{0,OutputLayout::Single,1,0,0}};final.tasks.push_back(std::move(task));
        }
        result.result_stage=final.id;result.stages.push_back(std::move(final));result.strategy_reason=strategy==JoinStrategy::Auto?"native Auto Broadcast / fixed-source policy / "+selection_reason:"native explicit BroadcastRight / complete build / once-only streamed coverage";
        validate_plan(result);return result;
    }

    // Each binary Join is a materialization boundary. A child can itself own a
    // Stage DAG; its terminal rows are repartitioned by this Join's actual key.
    // All producer Tasks contribute once to every matching consumer bucket.
    ExecutionPlan result;
    result.partition_count = buckets; result.partition_rule = PartitionRule::DuckDBHash;
    uint32_t next_stage = 1, next_exchange = 1;
    uint32_t parent_ids[2], edge_ids[2];
    for (size_t side = 0; side < 2; ++side) {
        auto &producer = producers[side];
        std::map<uint32_t, uint32_t> stage_ids, exchange_ids;
        for (const auto &stage : producer.stages) {
            stage_ids.emplace(stage.id, next_stage++);
            for (const auto &edge : stage.exchanges) exchange_ids.emplace(edge.id, next_exchange++);
        }
        parent_ids[side] = stage_ids.at(producer.result_stage);
        edge_ids[side] = next_exchange++;
        const auto &source = fragment.sources.at(side);
        const auto key = std::find_if(fragment.partitioning.keys.begin(), fragment.partitioning.keys.end(),
            [&](const auto &value) { return value.port == source.port; });
        require(key != fragment.partitioning.keys.end(), "Join Exchange key missing");
        for (auto &stage : producer.stages) {
            stage.id = stage_ids.at(stage.id);
            for (auto &edge : stage.exchanges) edge.id = exchange_ids.at(edge.id);
            for (auto &task : stage.tasks) {
                for (auto &input : task.inputs) if (input.producer)
                    input.producer->stage_id = stage_ids.at(input.producer->stage_id);
                for (auto &input : task.input_ports) if (input.exchange)
                    input.exchange = exchange_ids.at(input.exchange);
            }
            if (stage.id == parent_ids[side]) {
                require(stage_output_schema(stage) == source.schema, "Join child output signature");
                stage.exchanges.push_back({edge_ids[side], 0, ExchangeKind::Hash, buckets, key->field});
                for (auto &task : stage.tasks)
                    task.output_ports = {{0, OutputLayout::Hash, buckets, 0, key->field}};
            }
            result.stages.push_back(std::move(stage));
        }
    }
    PlanStage final; final.id = next_stage; final.native_fragment = std::move(fragment);
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task; task.id = bucket;
        for (size_t side = 0; side < 2; ++side) {
            const auto parent = std::find_if(result.stages.begin(), result.stages.end(),
                [&](const auto &stage) { return stage.id == parent_ids[side]; });
            PlanInputPort input; input.port = final.native_fragment->sources[side].port;
            input.kind = PartitionReadKind::Shuffle; input.exchange = edge_ids[side];
            for (const auto &producer : parent->tasks) {
                input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                PlanInput block; block.producer = ProducerPartition{parent->id, producer.id, bucket, 0};
                task.inputs.push_back(std::move(block));
            }
            task.input_ports.push_back(std::move(input));
        }
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        final.tasks.push_back(std::move(task));
    }
    result.result_stage = final.id; result.stages.push_back(std::move(final));
    result.strategy_reason = actual_sources.size() > 2 || result.stages.size() > 3 ?
        "native recursive Join tree / per-Join two-sided Hash Exchange" :
        (result.stages.back().native_fragment->partitioning.scope == NativePartitionScope::HashJoinAggregate ?
            "native Join hash partition reuse / complete grouped aggregate / no second Exchange" :
            "native two-sided Hash Exchange");
    if(strategy==JoinStrategy::BroadcastRight)result.strategy_reason+="; requested BroadcastRight unsatisfied / illegal build side or unsupported aggregate boundary / Hash fallback";
    validate_plan(result); return result;
}
ExecutionPlan lower_native_aggregate(d::Connection &owner, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets,JoinStrategy strategy,const NativeJoinSelector &join_selector) {
    require(plan.root && buckets && buckets<=4096,"aggregate graph/buckets");
    auto *complete = plan.root.get();
    while ((complete->type == d::LogicalOperatorType::LOGICAL_PROJECTION ||
        complete->type == d::LogicalOperatorType::LOGICAL_FILTER) && complete->children.size() == 1)
        complete = complete->children[0].get();
    const bool selected_broadcast=strategy==JoinStrategy::Auto && complete->type==d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && complete->children.size()==1 && bool(auto_broadcast_candidate(*complete->children[0],sources,buckets,join_selector));
    if (complete->type == d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY && strategy!=JoinStrategy::BroadcastRight && !selected_broadcast &&
        native_partitioned_group_key(*complete, buckets)) {
        // Every group is already complete in one Join bucket. Keep the original
        // aggregate, HAVING and result projection in that same native Task.
        return lower_native_query(owner, plan, sources, std::move(output_schema), buckets,strategy,join_selector);
    }
    if(strategy!=JoinStrategy::BroadcastRight && !selected_broadcast)if(auto partial=try_native_partial_aggregate(owner,plan,sources,output_schema,buckets,strategy,join_selector))return std::move(*partial);
    d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
    for(const auto &source:native_fragment_sources(*plan.root))register_native_fragment_source(connection,source);
    NativeLogicalPlan consumer;consumer.names=plan.names;consumer.types=plan.types;
    d::shared_ptr<d::Binder> binder;
    connection.context->RunFunctionInTransaction([&] {
        binder=d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(plan.root->Copy(*connection.context));
        consumer.root=std::move(binder->Bind(static_cast<d::SQLStatement &>(statement)).plan);
        consumer.root->ResolveOperatorTypes();
    });
    auto *aggregate=consumer.root.get();
    using O=d::LogicalOperatorType;
    while((aggregate->type==O::LOGICAL_FILTER || aggregate->type==O::LOGICAL_PROJECTION) && aggregate->children.size()==1)
        aggregate=aggregate->children[0].get();
    require(aggregate->type==O::LOGICAL_AGGREGATE_AND_GROUP_BY && aggregate->children.size()==1,
        "requires a single complete aggregate above supported inputs");
    auto &grouped=aggregate->Cast<d::LogicalAggregate>();
    auto &child=aggregate->children[0];
    const auto old_bindings=child->GetColumnBindings();
    NativeLogicalPlan producer;
    producer.types=child->types;
    const bool has_group=!grouped.groups.empty();
    if(has_group)producer.types.push_back(grouped.groups[0]->GetReturnType());
    // COUNT(*) can prune every visible input column; retain one row marker across Exchange.
    if(producer.types.empty())producer.types.push_back(d::LogicalType::BIGINT);
    if(!exchange_types_supported(producer.types))
        return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
            "native aggregate region / complete Gather / internal types retained until public projection",strategy,join_selector);
    const auto schema=native_intermediate_schema(producer.types);
    for(const auto &field:schema)producer.names.emplace_back(field.name);
    producer.root=std::move(child);
    connection.context->RunFunctionInTransaction([&] {
        d::vector<d::unique_ptr<d::Expression>> expressions;
        for(size_t i=0;i<old_bindings.size();++i)expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(
            d::Identifier(schema[i].name),producer.types[i],old_bindings[i]));
        if(has_group)expressions.push_back(grouped.groups[0]->Copy());
        if(expressions.empty())expressions.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
        projection->children.push_back(std::move(producer.root));projection->ResolveOperatorTypes();producer.root=std::move(projection);
    });
    auto result=lower_native_query(connection,producer,sources,schema,buckets,strategy,join_selector);
    uint32_t port=1;
    std::set<uint32_t> occupied;for(const auto &source:sources)occupied.insert(source.source.port);
    while(port<=128 && occupied.count(port))++port;
    require(port<=128,"no free aggregate Exchange port");
    NativeTaskSource exchange{port,"native-aggregate-input",schema};
    register_native_fragment_source(connection,native_source_definition(exchange));
    auto query=connection.TableFunction(native_source_function(port))->GetQueryNode();
    connection.context->RunFunctionInTransaction([&] {
        auto child_binder=d::Binder::CreateBinder(*connection.context,binder.get());
        child=std::move(child_binder->Bind(*query).plan);child->ResolveOperatorTypes();
        d::ColumnBindingReplacer replacer;
        auto bindings=child->GetColumnBindings();
        if(has_group)grouped.groups[0]=d::make_uniq<d::BoundColumnRefExpression>(producer.types.back(),bindings.back());
        bindings.resize(old_bindings.size());
        replacer.AddReplacements(old_bindings,bindings);replacer.VisitOperator(*consumer.root);
        consumer.root->ResolveOperatorTypes();d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    auto &parent=result.stages.back();
    const auto parent_id=parent.id;
    uint32_t exchange_id=1;
    for(const auto &stage:result.stages)for(const auto &edge:stage.exchanges)exchange_id=std::max(exchange_id,edge.id+1);
    PlanStage final;final.id=parent_id+1;
    final.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),{exchange},std::move(output_schema));
    const bool hash=final.native_fragment->partitioning.scope==NativePartitionScope::HashAggregate;
    const uint32_t key=hash?final.native_fragment->partitioning.keys[0].field:0;
    parent.exchanges.push_back({exchange_id,0,hash?ExchangeKind::Hash:ExchangeKind::Gather,hash?buckets:1,key});
    if(hash)for(auto &task:parent.tasks)task.output_ports={{0,OutputLayout::Hash,buckets,0,key}};
    for(uint32_t bucket=0;bucket<(hash?buckets:1);++bucket) {
        PlanTask task;task.id=bucket;
        PlanInputPort input;input.port=port;input.kind=hash?PartitionReadKind::Shuffle:PartitionReadKind::Gather;input.exchange=exchange_id;
        for(const auto &producer_task:parent.tasks){
            input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
            PlanInput block;block.producer=ProducerPartition{parent_id,producer_task.id,bucket,0};task.inputs.push_back(block);
        }
        task.input_ports.push_back(std::move(input));task.output_ports={{0,OutputLayout::Single,1,0,0}};
        final.tasks.push_back(std::move(task));
    }
    result.result_stage=final.id;result.stages.push_back(std::move(final));
    result.strategy_reason=sources.size()==1 ?
        (hash?"native single-source scan followed by grouped Hash Exchange":"native single-source scan followed by complete aggregate Gather") :
        (hash?"native Hash Join followed by grouped Hash Exchange":"native Hash Join followed by complete aggregate Gather");
    validate_plan(result);return result;
}
ExecutionPlan lower_native_order(d::Connection &owner, const NativeLogicalPlan &plan,
    const std::vector<NativeSourceFiles> &sources, Schema output_schema, uint32_t buckets, bool aggregate,JoinStrategy strategy,const NativeJoinSelector &join_selector,bool terminal_range) {
    require(plan.root && buckets && buckets<=4096,"ordered graph/buckets");
    if(native_fragment_sources(*plan.root).empty()) {
        NativeLogicalPlan complete;complete.names=plan.names;complete.types=plan.types;
        owner.context->RunFunctionInTransaction([&] {complete.root=plan.root->Copy(*owner.context);});
        PlanStage stage;stage.id=1;
        stage.native_fragment=native_task_fragment(serialize_native_fragment(owner,complete),{},std::move(output_schema));
        PlanTask task;task.id=0;task.output_ports={{0,OutputLayout::Single,1,0,0}};stage.tasks.push_back(std::move(task));
        ExecutionPlan result;result.partition_count=buckets;result.partition_rule=PartitionRule::DuckDBHash;
        result.result_stage=1;result.stages.push_back(std::move(stage));
        result.strategy_reason="native source-free global order/limit / complete result";
        validate_plan(result);return result;
    }
    d::Connection connection(d::DatabaseInstance::GetDatabase(*owner.context));
    for(const auto &source:native_fragment_sources(*plan.root))register_native_fragment_source(connection,source);
    NativeLogicalPlan consumer;consumer.names=plan.names;consumer.types=plan.types;
    d::shared_ptr<d::Binder> binder;
    connection.context->RunFunctionInTransaction([&] {
        binder=d::Binder::CreateBinder(*connection.context);
        d::LogicalPlanStatement statement(plan.root->Copy(*connection.context));
        consumer.root=std::move(binder->Bind(static_cast<d::SQLStatement &>(statement)).plan);
        consumer.root->ResolveOperatorTypes();
    });
    using O=d::LogicalOperatorType;
    auto *op=consumer.root.get();d::unique_ptr<d::LogicalOperator> *cut=nullptr;
    bool sorted=false,limited=false,topn=false;
    d::LogicalTopN *candidate_order=nullptr;d::LogicalOrder *range_order=nullptr;
    size_t global_operators=0;
    while(op->children.size()==1) {
        if(op->type==O::LOGICAL_ORDER_BY || op->type==O::LOGICAL_LIMIT || op->type==O::LOGICAL_TOP_N) {
            sorted=sorted || op->type==O::LOGICAL_ORDER_BY || op->type==O::LOGICAL_TOP_N;
            limited=limited || op->type==O::LOGICAL_LIMIT || op->type==O::LOGICAL_TOP_N;
            topn=topn || op->type==O::LOGICAL_TOP_N;
            cut=&op->children[0];++global_operators;
            if(op->type==O::LOGICAL_TOP_N)candidate_order=&op->Cast<d::LogicalTopN>();
            if(op->type==O::LOGICAL_ORDER_BY)range_order=&op->Cast<d::LogicalOrder>();
        } else if(op->type!=O::LOGICAL_PROJECTION)break;
        op=op->children[0].get();
    }
    // Unbounded LIMIT NULL / OFFSET 0 can disappear during native optimization.
    if(!cut)return aggregate?lower_native_aggregate(connection,consumer,sources,std::move(output_schema),buckets,strategy,join_selector):
        lower_native_query(connection,consumer,sources,std::move(output_schema),buckets,strategy,join_selector);
    // Native optimizers may lift the public CAST above Top-N. Do not export
    // the wider SUM state below it as a public Exchange field or narrow it early.
    if(!exchange_types_supported((*cut)->types))
        return complete_native_region(connection,consumer,sources,std::move(output_schema),buckets,
            "native ordered region / complete Gather / internal types retained until public projection",strategy,join_selector);
    const auto public_bindings=consumer.root->GetColumnBindings();
    NativeLogicalPlan producer;producer.root=std::move(*cut);producer.types=producer.root->types;
    const auto old_bindings=producer.root->GetColumnBindings();
    const auto schema=native_intermediate_schema(producer.types);
    for(const auto &field:schema)producer.names.emplace_back(field.name);
    std::string pruning_reason="requires a finite direct-column Top-N";
    std::optional<NativeTopNContract> requested_topn;
    if(candidate_order && global_operators==1 && cut==&candidate_order->children[0] &&
        candidate_order->limit>0 && !candidate_order->unpruned_offset.IsValid()) {
        const auto maximum=static_cast<uint64_t>(std::numeric_limits<int64_t>::max());
        if(candidate_order->limit<=maximum && candidate_order->offset<=maximum-candidate_order->limit) {
            NativeTopNContract contract{NativeTopNRole::Global,candidate_order->limit,candidate_order->offset,{}};
            bool direct=!candidate_order->orders.empty();
            for(const auto &order:candidate_order->orders) {
                if(order.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF) {direct=false;break;}
                const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();
                const auto found=std::find(old_bindings.begin(),old_bindings.end(),ref.Binding());
                if(ref.Depth() || found==old_bindings.end()) {direct=false;break;}
                const auto index=static_cast<uint32_t>(found-old_bindings.begin());
                if(index>=producer.types.size() || producer.types[index]!=ref.GetReturnType() ||
                    (order.type!=d::OrderType::ASCENDING && order.type!=d::OrderType::DESCENDING) ||
                    (order.null_order!=d::OrderByNullType::NULLS_FIRST && order.null_order!=d::OrderByNullType::NULLS_LAST)) {
                    direct=false;break;
                }
                contract.keys.push_back({index,order.type==d::OrderType::DESCENDING,
                    order.null_order==d::OrderByNullType::NULLS_FIRST});
            }
            if(direct)requested_topn=std::move(contract);
        } else pruning_reason="candidate bound exceeds INT64_MAX";
    }
    connection.context->RunFunctionInTransaction([&] {
        d::vector<d::unique_ptr<d::Expression>> fields;
        for(size_t i=0;i<old_bindings.size();++i)fields.push_back(d::make_uniq<d::BoundColumnRefExpression>(
            d::Identifier(schema[i].name),producer.types[i],old_bindings[i]));
        auto projection=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(fields));
        projection->children.push_back(std::move(producer.root));projection->ResolveOperatorTypes();
        producer.root=std::move(projection);
    });
    auto result=aggregate?lower_native_aggregate(connection,producer,sources,schema,buckets,strategy,join_selector):
        lower_native_query(connection,producer,sources,schema,buckets,strategy,join_selector);
    if(terminal_range && range_order && !limited && global_operators==1 && buckets>1 && result.stages.back().tasks.size()>1){
        bool eligible=true;auto *prefix=consumer.root.get();
        while(prefix!=range_order && prefix->type==O::LOGICAL_PROJECTION && prefix->children.size()==1){for(const auto &field:prefix->expressions)eligible=eligible && field->GetExpressionClass()==d::ExpressionClass::BOUND_COLUMN_REF;prefix=prefix->children[0].get();}
        eligible=eligible && prefix==range_order && result.stages.back().native_fragment && !result.stages.back().native_fragment->range;
        for(const auto &task:result.stages.back().tasks)eligible=eligible && task.output_ports.size()==1 && task.output_ports[0].port==0 && task.output_ports[0].layout==OutputLayout::Single;
        std::vector<NativeTopNKey> keys;
        for(const auto &order:range_order->orders){
            if(order.expression->GetExpressionClass()!=d::ExpressionClass::BOUND_COLUMN_REF){eligible=false;break;}
            const auto &ref=order.expression->Cast<d::BoundColumnRefExpression>();const auto found=std::find(old_bindings.begin(),old_bindings.end(),ref.Binding());
            if(ref.Depth() || found==old_bindings.end() || ref.GetReturnType()!=producer.types[found-old_bindings.begin()] || (order.type!=d::OrderType::ASCENDING && order.type!=d::OrderType::DESCENDING) || (order.null_order!=d::OrderByNullType::NULLS_FIRST && order.null_order!=d::OrderByNullType::NULLS_LAST)){eligible=false;break;}
            keys.push_back({static_cast<uint32_t>(found-old_bindings.begin()),order.type==d::OrderType::DESCENDING,order.null_order==d::OrderByNullType::NULLS_FIRST});
        }
        if(eligible && !keys.empty() && native_range_type(producer.types[keys[0].column_index]) && schema.size()<9999)
            return lower_range_order(connection,*binder,std::move(result),consumer,*cut,old_bindings,public_bindings,schema,output_schema,buckets,keys,sources);
    }
    std::optional<NativeTaskFragment> local_candidates;
    if(requested_topn) {
        const auto &parent=result.stages.back();
        const auto scope=parent.native_fragment->partitioning.scope;
        const bool partitioned=scope==NativePartitionScope::RowLocal || scope==NativePartitionScope::HashJoin ||
            scope==NativePartitionScope::HashAggregate || scope==NativePartitionScope::HashJoinAggregate;
        if(parent.tasks.size()>1 && partitioned) {
            // Rebuild only the terminal computation in a private proxy context.
            // In particular, Join Exchange ports must not overwrite this global
            // consumer's independent input proxy definitions.
            d::Connection local_connection(d::DatabaseInstance::GetDatabase(*owner.context));
            auto local=restore_native_task_plan(local_connection,*parent.native_fragment);
            local_connection.context->RunFunctionInTransaction([&] {
                const auto bindings=local.root->GetColumnBindings();
                require(bindings.size()==schema.size() && local.types==producer.types,"local Top-N output signature");
                d::vector<d::BoundOrderByNode> orders;
                for(const auto &key:requested_topn->keys)orders.emplace_back(
                    key.descending?d::OrderType::DESCENDING:d::OrderType::ASCENDING,
                    key.nulls_first?d::OrderByNullType::NULLS_FIRST:d::OrderByNullType::NULLS_LAST,
                    d::make_uniq<d::BoundColumnRefExpression>(local.types[key.column_index],bindings[key.column_index]));
                // A fresh node has no global dynamic filter or row-group pruning
                // offset. Each partition keeps K candidates, never a local OFFSET.
                auto top=d::make_uniq<d::LogicalTopN>(std::move(orders),
                    requested_topn->limit+requested_topn->offset,0);
                top->children.push_back(std::move(local.root));top->ResolveOperatorTypes();
                local.root=std::move(top);
            });
            local_candidates=native_task_fragment(serialize_native_topn_fragment(local_connection,local,NativeTopNRole::Local),
                parent.native_fragment->sources,schema);
        } else pruning_reason=parent.tasks.size()<=1?"one upstream Task":"upstream fragment has no independent complete domain";
    }
    uint32_t port=1;std::set<uint32_t> used;
    for(const auto &source:sources)used.insert(source.source.port);
    while(port<=128 && used.count(port))++port;
    require(port<=128,"no free global order input port");
    NativeTaskSource exchange{port,"native-global-order-input",schema};
    register_native_fragment_source(connection,native_source_definition(exchange));
    auto query=connection.TableFunction(native_source_function(port))->GetQueryNode();
    connection.context->RunFunctionInTransaction([&] {
        auto child_binder=d::Binder::CreateBinder(*connection.context,binder.get());
        *cut=std::move(child_binder->Bind(*query).plan);(*cut)->ResolveOperatorTypes();
        d::ColumnBindingReplacer replacer;replacer.AddReplacements(old_bindings,(*cut)->GetColumnBindings());
        replacer.VisitOperator(*consumer.root);consumer.root->ResolveOperatorTypes();
        d::Planner::VerifyPlan(*connection.context,consumer.root);
    });
    uint32_t exchange_id=1;
    for(const auto &stage:result.stages)for(const auto &edge:stage.exchanges)exchange_id=std::max(exchange_id,edge.id+1);
    auto &parent=result.stages.back();const auto parent_id=parent.id;
    parent.exchanges.push_back({exchange_id,0,ExchangeKind::Gather,1,0});
    PlanStage final;final.id=parent_id+1;
    if(local_candidates) {
        auto global=native_task_fragment(serialize_native_topn_fragment(connection,consumer,NativeTopNRole::Global),{exchange},output_schema);
        if(global.topn && *global.topn==*requested_topn && local_candidates->topn &&
            local_candidates->topn->keys==global.topn->keys) {
            parent.native_fragment=std::move(*local_candidates);final.native_fragment=std::move(global);
        } else pruning_reason="global candidate ordering identity mismatch";
    }
    if(!final.native_fragment)
        final.native_fragment=native_task_fragment(serialize_native_fragment(connection,consumer),{exchange},std::move(output_schema));
    require(final.native_fragment->partitioning.scope==NativePartitionScope::Single,"global order requires complete input");
    PlanTask task;task.id=0;PlanInputPort input;input.port=port;input.kind=PartitionReadKind::Gather;input.exchange=exchange_id;
    for(const auto &producer_task:parent.tasks) {
        input.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
        PlanInput block;block.producer=ProducerPartition{parent_id,producer_task.id,0,0};task.inputs.push_back(block);
    }
    task.input_ports.push_back(std::move(input));task.output_ports={{0,OutputLayout::Single,1,0,0}};
    final.tasks.push_back(std::move(task));result.result_stage=final.id;result.stages.push_back(std::move(final));
    if(result.stages.back().native_fragment->topn) {
        result.strategy_reason+=" / partition-local Top-N candidates " +
            std::to_string(requested_topn->limit+requested_topn->offset) +
            " / global Gather / final Top-N with OFFSET/LIMIT";
    } else result.strategy_reason+=topn?(" / global Gather / DuckDB Top-N (no partition-local pruning: "+pruning_reason+")"):
        sorted?(limited?" / global Gather / ORDER BY and LIMIT/OFFSET (no partition-local pruning)":
            " / global Gather / ORDER BY (no partition-local pruning)"):
        " / global Gather / LIMIT/OFFSET (no partition-local pruning)";
    validate_plan(result);return result;
}
} // namespace cspark
