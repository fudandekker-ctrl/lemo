#include "slice_semantics.hpp"
#include "aggregate_semantics.hpp"
#include "window_semantics.hpp"
#include "series_semantics.hpp"
#include "scoped_series.hpp"
#include "subquery_consumer_lowering.hpp"
#include "subquery_lowering.hpp"
#include "semantic_demand.hpp"
#include "unique_lowering.hpp"
#include "cspark/master/relational_planning.hpp"
#include "bound_aggregation.hpp"
#include "graph_builder.hpp"
#include "fragment_boundaries.hpp"
#include "exchange_reuse.hpp"
#include <sstream>
#include <iomanip>
#include <algorithm>
#include <set>
#include <tuple>
#include <functional>

namespace cspark {
namespace {
using namespace typed_lowering;
// LIMIT 0 does not initialize its input. Enforce that demand before creating
// Stage/Task dependencies, independently of optional relational rewrites.
BoundPlan lower_zero_limit_inputs(const BoundPlan &input) {
    validate_bound_plan(input);require(bool(input.graph),"relational planning requires an operator graph");auto result=input;auto &graph=*result.graph;bool changed=false;
    for(auto &node:graph.operators.nodes)if(node.kind==LocalNodeKind::Limit && node.limit && !*node.limit){
        node.kind=LocalNodeKind::Empty;node.children.clear();node.limit.reset();node.offset=0;changed=true;
    }
    if(!changed)return result;
    graph.operators.version=std::max<uint32_t>(graph.operators.version,35);
    std::map<uint32_t,const LocalPlanNode *> nodes;for(const auto &node:graph.operators.nodes)nodes.emplace(node.id,&node);
    std::set<uint32_t> needed,ports;
    std::function<void(uint32_t)> visit=[&](uint32_t id){if(!needed.insert(id).second)return;const auto &node=*nodes.at(id);
        if(node.kind==LocalNodeKind::Input)ports.insert(node.input_port);for(auto child:node.children)visit(child);
    };
    for(const auto &output:graph.operators.outputs)visit(output.node);
    graph.operators.nodes.erase(std::remove_if(graph.operators.nodes.begin(),graph.operators.nodes.end(),[&](const auto &node){return !needed.count(node.id);}),graph.operators.nodes.end());
    graph.operators.inputs.erase(std::remove_if(graph.operators.inputs.begin(),graph.operators.inputs.end(),[&](const auto &port){return !ports.count(port.id);}),graph.operators.inputs.end());
    graph.sources.erase(std::remove_if(graph.sources.begin(),graph.sources.end(),[&](const auto &source){return !ports.count(source.id);}),graph.sources.end());
    graph.shared_roots.erase(std::remove_if(graph.shared_roots.begin(),graph.shared_roots.end(),[&](uint32_t id){return !needed.count(id);}),graph.shared_roots.end());
    validate_bound_plan(result);return result;
}
// Compile-only evaluation proofs have served the mandatory lowering passes.
// Require a fully executable graph before optional rewrites can change owners.
BoundPlan finish_semantic_lowering(BoundPlan plan) {
    auto &graph = *plan.graph;
    require(graph.subqueries.empty() && graph.shared_scopes.empty() && graph.uniques.empty() &&
        graph.slices.empty() && graph.project_sets.empty() && graph.aggregate_filters.empty() &&
        graph.aggregate_passthroughs.empty() && graph.empty_aggregates.empty(),
        "unresolved compile semantics after mandatory lowering");
    graph.aggregate_demands.clear();
    graph.blocking_demands.clear();
    plan.format_version = graph.shared_roots.empty() ? 4 : 5;
    validate_bound_plan(plan);
    return plan;
}
bool single(const RelationalProperties &properties) {
    return properties.partitioning == OutputPartitioning::Single;
}
// Structural cardinality proof, independent of partition count or estimated
// selectivity. A global aggregate emits one row, including for an empty input.
bool scalar_aggregate(const BoundGraphView &view, uint32_t id) {
    for (;;) {
        const auto &node = view.node(id);
        if (node.kind == LocalNodeKind::Aggregate) return node.expressions.empty();
        if (node.children.size() != 1 || (node.kind != LocalNodeKind::Project &&
            node.kind != LocalNodeKind::Filter && node.kind != LocalNodeKind::Sort &&
            node.kind != LocalNodeKind::Limit)) return false;
        id = node.children[0];
    }
}
uint32_t projected_field(const LocalPlanNode &node, uint32_t input_field) {
    for (size_t i = 0; i < node.expressions.size(); ++i) {
        const auto &e = node.expressions[i];
        if (e->kind == ExpressionKind::Column && e->relation_id == 0 && e->column_id == input_field)
            return node.schema[i].id;
    }
    return 0;
}
// Size hints describe a fixed source bag. Do not invent selectivity or carry
// estimates through joins/aggregates, where cardinality may multiply. Checked
// expressions retain their existing evaluation boundary.
std::optional<TableStatistics> source_size_hint(const BoundGraphView &view,const LocalPlanNode &node,
    const TableCatalog &sources,const std::map<uint32_t,std::optional<TableStatistics>> &hints) {
    if(node.kind==LocalNodeKind::Input) {
        const auto actual=sources.find(view.source(node.input_port).table);
        if(actual!=sources.end())return actual->second.statistics;
    } else if(node.children.size()==1 && (node.kind==LocalNodeKind::Project || node.kind==LocalNodeKind::Filter)) {
        if(node.predicate && expression_requires_acceptance(*node.predicate))return {};
        if(std::any_of(node.expressions.begin(),node.expressions.end(),[](const auto &e){return expression_requires_acceptance(e);}))return {};
        return hints.at(node.children[0]); // Keep full rows/bytes; no guessed reduction.
    }
    return {};
}
void choose_map_join(const LocalPlanNode &node,const std::vector<RelationalProperties> &inputs,
    const std::map<uint32_t,std::optional<TableStatistics>> &hints,uint32_t partitions,RelationalDecision &decision) {
    const bool inner=node.kind==LocalNodeKind::InnerJoin;
    if(!inner && node.kind!=LocalNodeKind::LeftSemiJoin)return;
    if(!node.predicate || !equi_join_keys(*node.predicate))return;
    std::optional<unsigned> build;
    for(unsigned side=inner?0:1;side<2;++side) {
        const auto &hint=hints.at(node.children[side]);
        if(!hint || !hint->rows_known || !hint->data_bytes_known || hint->data_bytes>8*1024*1024 || hint->rows>100000 ||
            hint->data_bytes>(64*1024*1024)/partitions)continue;
        if(!build || std::tie(hint->data_bytes,hint->rows)<
            std::tie(hints.at(node.children[*build])->data_bytes,hints.at(node.children[*build])->rows))build=side;
    }
    if(!build)return;
    const unsigned probe=1-*build;const auto &size=*hints.at(node.children[*build]);
    decision.implementation=inner?RelationalImplementation::BroadcastHashJoin:RelationalImplementation::BroadcastLeftJoin;
    decision.inputs={{DataDistribution::Preserve,0},{DataDistribution::Preserve,0}};
    decision.inputs[*build].distribution=DataDistribution::Broadcast;
    decision.output={};
    if(single(inputs[probe]))decision.output.partitioning=OutputPartitioning::Single;
    else if(inputs[probe].partitioning==OutputPartitioning::Hash) {
        for(size_t i=0;i<node.expressions.size();++i) {
            const auto &e=node.expressions[i];
            if(e->kind==ExpressionKind::Column && e->relation_id==probe && e->column_id==inputs[probe].key_field) {
                decision.output.partitioning=OutputPartitioning::Hash;decision.output.key_field=node.schema[i].id;break;
            }
        }
    }
    decision.reason="auto MapJoin build="+std::to_string(*build)+" stored_bytes="+std::to_string(size.data_bytes)+
        " rows_upper="+std::to_string(size.rows)+" limits=8388608_stored_bytes,100000_rows,67108864_estimated_transfer_bytes; preserve probe distribution";
}
void choose_cost_join(const BoundGraphView &view, const LocalPlanNode &node,
    const std::vector<RelationalProperties> &inputs, const std::map<uint32_t,RelationalStatistics> &statistics,
    uint32_t partitions, bool hash_satisfaction, RelationalDecision &decision, CostDecisionDiagnostic &diagnostic) {
    const bool inner=node.kind==LocalNodeKind::InnerJoin;
    const std::array<JoinCostInput,2> candidates{{
        {view.node(node.children[0]).schema,inputs[0],statistics.at(node.children[0])},
        {view.node(node.children[1]).schema,inputs[1],statistics.at(node.children[1])}}};
    diagnostic=evaluate_join_candidates(node.id,node.kind,node.predicate?*node.predicate:Expression{},candidates,partitions,hash_satisfaction);
    for(size_t i=0;i<diagnostic.inputs.size();++i)diagnostic.inputs[i].node=node.children[i];
    if(diagnostic.reason==CostReason::UnsupportedOperator || diagnostic.reason==CostReason::UnsupportedKeys)return;
    decision=select_relational_implementation(view,node.id,inputs,JoinStrategy::Shuffle);
    if(!diagnostic.candidates[0].estimated_cost) {
        decision.reason+="; CBO missing/overflow statistics; Hash fallback ("+std::string(cost_reason_name(diagnostic.reason))+")";return;
    }
    const auto hash_cost=*diagnostic.candidates[0].estimated_cost;
    long double selected_cost=hash_cost;std::optional<unsigned> build;
    for(const auto &candidate:diagnostic.candidates)if(candidate.selected && candidate.build_side) {
        build=*candidate.build_side;selected_cost=*candidate.estimated_cost;
    }
    if (build) {
        const unsigned probe = 1 - *build;
        decision.implementation = inner ? RelationalImplementation::BroadcastHashJoin : RelationalImplementation::BroadcastLeftJoin;
        decision.inputs = {{DataDistribution::Preserve,0},{DataDistribution::Preserve,0}};
        decision.inputs[*build].distribution = DataDistribution::Broadcast;
        decision.output = {};
        if (single(inputs[probe])) decision.output.partitioning = OutputPartitioning::Single;
        else if (inputs[probe].partitioning == OutputPartitioning::Hash)
            for (size_t i = 0; i < node.expressions.size(); ++i) {
                const auto &e = node.expressions[i];
                if (e->kind == ExpressionKind::Column && e->relation_id == probe && e->column_id == inputs[probe].key_field) {
                    decision.output.partitioning = OutputPartitioning::Hash; decision.output.key_field = node.schema[i].id; break;
                }
            }
    }
    std::ostringstream reason;
    reason << "CBO transfer model hash=" << hash_cost << " selected=" << selected_cost
        << " logical_bytes; build=" << (build ? std::to_string(*build) : "none")
        << "; strict saving, row/payload/replication guards; estimates are not RAM bounds";
    for(const auto &candidate:diagnostic.candidates)reason<<"; "<<candidate.candidate<<"="<<cost_reason_name(candidate.reason);
    decision.reason = reason.str();
}
LocalPlan physical_fragment(const LocalPlanNode &node,const std::vector<Schema> &schemas,uint32_t version) {
    LocalPlan result; result.version=version;
    for(uint32_t i=0;i<schemas.size();++i){
        result.inputs.push_back({i,schemas[i]});LocalPlanNode leaf;leaf.id=i;leaf.input_port=i;leaf.schema=schemas[i];
        result.nodes.push_back(std::move(leaf));
    }
    auto operation=node;operation.id=result.nodes.size();operation.children.clear();operation.input_port=0;
    for(uint32_t i=0;i<schemas.size();++i)operation.children.push_back(i);
    result.nodes.push_back(operation);result.outputs={{0,operation.id,true}};
    validate_local_plan(result);return result;
}
LocalPlan fragment(const BoundGraphView &view,const LocalPlanNode &node) {
    std::vector<Schema> schemas;for(auto child:node.children)schemas.push_back(view.node(child).schema);
    return physical_fragment(node,schemas,view.graph().operators.version);
}
// Evaluate a computed partition key once per row in the existing Project path.
// Hidden fields are local physical values and never alter the public output.
Expression prepare_key(GraphBuilder &builder,uint32_t &input,const Expression &expression,const Schema &reserved) {
    if(expression->kind==ExpressionKind::Column)return expression;
    LocalPlanNode project;project.kind=LocalNodeKind::Project;project.schema=builder.dataset(input).schema;
    uint32_t id=1;for(const auto &field:project.schema)project.expressions.push_back(column(field));
    while(std::any_of(project.schema.begin(),project.schema.end(),[&](const auto &f){return f.id==id;}) ||
          std::any_of(reserved.begin(),reserved.end(),[&](const auto &f){return f.id==id;}))++id;
    std::string name="__cspark_partition_key";
    while(std::any_of(project.schema.begin(),project.schema.end(),[&](const auto &f){return f.name==name;}) || std::any_of(reserved.begin(),reserved.end(),[&](const auto &f){return f.name==name;}))name+='_';
    ColumnField field{id,name,expression->type,expression->nullable};
    project.schema.push_back(field);project.expressions.push_back(expression);
    input=builder.unary(input,std::move(project));return column(field);
}
uint32_t partial_aggregate(GraphBuilder &builder,uint32_t parent,const LocalPlanNode &node,uint32_t partitions){
    AggregateQuery query; const auto groups = node.expressions.size();
    for(size_t i=0;i<groups;++i)query.groups.push_back({node.schema[i],node.expressions[i]});
    for (size_t i = 0; i < node.aggregates.size(); ++i) {
        const auto &aggregate=node.aggregates[i];auto argument=aggregate.argument;
        if(!aggregate.arguments.empty()){
            // Count only needs the row's all-non-NULL predicate, not
            // a materialized tuple. Keep its short-circuit order and
            // let existing acceptance handling materialize the whole
            // CASE when necessary, never its individual arguments.
            std::vector<Expression> nulls;
            for(const auto &value:aggregate.arguments)nulls.push_back(null_test_expression(value,false));
            argument=case_expression({boolean_expression(ExpressionKind::Or,nulls),null_expression({}),cast_expression(integer_expression(1),{})});
        }
        query.aggregates.push_back({aggregate.kind, node.schema[groups + i], argument});
    }
    query.output_schema = node.schema; for (const auto &f : node.schema) query.outputs.push_back(column(f));
    return append_aggregation(builder,parent,query,partitions);
}
uint32_t range_sort(GraphBuilder &builder,uint32_t parent,const LocalPlanNode &requested,uint32_t partitions,uint32_t version){
    version=std::max<uint32_t>(version,39);
    auto key=prepare_key(builder,parent,requested.sort_keys.front().expression,requested.schema);
    const auto source=builder.dataset(parent).schema;
    // The metadata pass and range producers consume the same evaluated bag.
    auto shared=std::find_if(builder.graph.datasets.begin(),builder.graph.datasets.end(),[&](const auto &d){return d.id==parent;});
    shared->shared_materialization=true;
    auto name=[&](std::string value){while(std::any_of(source.begin(),source.end(),[&](const auto &f){return f.name==value;}))value+='_';return value;};
    ColumnField low{1,name("__cspark_range_low"),key->type,true},high{2,name("__cspark_range_high"),key->type,true};
    AggregateQuery query;query.aggregates={{LocalAggregateKind::Min,low,key},{LocalAggregateKind::Max,high,key}};
    query.output_schema={low,high};query.outputs={column(low),column(high)};
    auto bounds=append_aggregation(builder,parent,query,partitions);
    LocalPlanNode routed;routed.kind=LocalNodeKind::NestedLoopJoin;routed.schema=source;
    uint32_t id=1;while(std::any_of(source.begin(),source.end(),[&](const auto &f){return f.id==id;}) || std::any_of(requested.schema.begin(),requested.schema.end(),[&](const auto &f){return f.id==id;}))++id;
    ColumnField bucket{id,name("__cspark_range_bucket"),{},false};
    for(const auto &field:source)routed.expressions.push_back(column(field));
    auto flag=[](bool value){return std::make_shared<const BoundExpression>(BoundExpression{ExpressionKind::BooleanLiteral,{TypeKind::Boolean},false,0,0,{},{},value?1:0,{}});};
    routed.schema.push_back(bucket);routed.expressions.push_back(scalar_expression("__cspark_range_bucket",{
        key,column(low,1),column(high,1),integer_expression(partitions),flag(requested.sort_keys.front().descending),flag(requested.sort_keys.front().nulls_first)}));
    auto prepare=physical_fragment(routed,{source,builder.dataset(bounds).schema},version);
    parent=builder.apply(std::move(prepare),{{parent,0,DataDistribution::Preserve,0},{bounds,1,DataDistribution::Broadcast,0}}).front();
    auto sorted=requested;sorted.kind=LocalNodeKind::PartitionSort;sorted.schema=builder.dataset(parent).schema;sorted.sort_keys.front().expression=key;
    auto local=physical_fragment(sorted,{sorted.schema},version);
    parent=builder.apply(std::move(local),{{parent,0,DataDistribution::Range,bucket.id}}).front();
    LocalPlanNode output;output.kind=LocalNodeKind::Project;output.schema=requested.schema;
    for(const auto &field:requested.schema)output.expressions.push_back(column(field));
    return builder.unary(parent,std::move(output));
}
// Stage templates are indexed once even when many tasks share the fragment.
class FragmentLookup {
public:
    explicit FragmentLookup(const ExecutionPlan &plan) {
        for (const auto &stage : plan.stages) for (const auto &task : stage.tasks) {
            require(bool(task.local_plan) || bool(stage.local_plan), "relational link requires a typed fragment");
            const auto *fragment = task.local_plan ? &*task.local_plan : &*stage.local_plan;
            tasks_.emplace(std::make_pair(stage.id, task.id), fragment);
            if (!nodes_.count(fragment)) for (const auto &node : fragment->nodes)
                nodes_[fragment].emplace(node.id, &node);
        }
    }
    const LocalPlan &fragment(const RelationalFragmentLink &link) const {
        const auto found = tasks_.find({link.stage, link.task});
        require(found != tasks_.end(), "link refers to missing Stage/Task");
        return *found->second;
    }
    const LocalPlanNode &node(const RelationalFragmentLink &link) const {
        const auto &nodes = nodes_.at(&fragment(link));
        const auto found = nodes.find(link.node);
        require(found != nodes.end(), "link refers to missing fragment node");
        return *found->second;
    }
private:
    std::map<std::pair<uint32_t,uint32_t>, const LocalPlan *> tasks_;
    std::map<const LocalPlan *, std::map<uint32_t, const LocalPlanNode *>> nodes_;
};
void source_matches(const BoundRelation &relation, const TableDefinition &actual) {
    require(actual.schema == relation.definition.schema, "stale graph source Schema");
    const auto &expected = relation.definition.snapshot;
    require(bool(actual.snapshot) == bool(expected), "graph snapshot mode");
    if (expected) {
        const auto &a = *actual.snapshot, &b = *expected;
        require(a.table_id == b.table_id && a.metadata_uri == b.metadata_uri &&
            a.catalog_revision == b.catalog_revision && a.snapshot_id == b.snapshot_id, "stale graph snapshot");
    }
}
}
RelationalDecision select_relational_implementation(const BoundGraphView &view, uint32_t id,
    const std::vector<RelationalProperties> &inputs, JoinStrategy strategy) {
    using namespace typed_lowering;
    const auto &node = view.node(id);
    require(inputs.size() == node.children.size(), "physical input property count");
    require(strategy == JoinStrategy::Auto || strategy == JoinStrategy::Shuffle ||
        strategy == JoinStrategy::BroadcastRight, "unknown Join strategy");
    RelationalDecision decision; decision.inputs.resize(inputs.size());
    if (node.kind == LocalNodeKind::Input) {
        decision.implementation = RelationalImplementation::Source;
        decision.reason = "fixed relational source; splitting deferred to RDD planning";
    } else if(node.kind==LocalNodeKind::Empty || node.kind==LocalNodeKind::Values || node.kind==LocalNodeKind::IntegerSeries) {
        decision.implementation=RelationalImplementation::Partition;decision.output.partitioning=OutputPartitioning::Single;
        decision.reason=node.kind==LocalNodeKind::IntegerSeries?"typed integer generator; one logical partition":"typed literal relation; no source dependency and one logical partition";
        if(!inputs.empty()){if(!single(inputs[0]))decision.inputs[0].distribution=DataDistribution::Gather;decision.reason="typed VALUES row expressions over the complete input domain";}
    } else if(node.kind==LocalNodeKind::ScalarSubquery){
        decision.implementation=RelationalImplementation::CompleteAggregate;
        decision.inputs={{DataDistribution::Gather,0}};decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="explicit complete grouping sets, subtotal identity and empty total";
    } else if(is_window_node(node.kind) || node.kind==LocalNodeKind::GroupingSets || node.kind==LocalNodeKind::Intersect ||
              node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except ||
              node.kind==LocalNodeKind::ExceptAll || node.kind==LocalNodeKind::LeftJoin ||
              node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin ||
              node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin ||
              node.kind==LocalNodeKind::RightAntiJoin || node.kind==LocalNodeKind::LeftMarkJoin) {
        std::vector<const Schema *> schemas;
        for (auto child : node.children) schemas.push_back(&view.node(child).schema);
        const auto keys=matching_partition_keys(node,schemas);
        const bool left=node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::LeftSemiJoin ||
            node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::LeftMarkJoin;
        const bool broadcast=left && (keys.empty() || strategy==JoinStrategy::BroadcastRight);
        if (broadcast) {
            decision.implementation=RelationalImplementation::BroadcastLeftJoin;
            decision.inputs[1].distribution=DataDistribution::Broadcast;
            if(single(inputs[0]))decision.output.partitioning=OutputPartitioning::Single;
            decision.reason="complete right broadcast; preserves null-aware/non-equi matching";
        } else if (!keys.empty()) {
            decision.implementation=is_window_node(node.kind)?RelationalImplementation::HashWindow:
                node.predicate?RelationalImplementation::HashOuterJoin:RelationalImplementation::HashSetOperation;
            for(size_t side=0;side<keys.size();++side)
                decision.inputs[side]={DataDistribution::Hash,keys[side]->column_id};
            // Full outer NULL synthesis does not preserve an individual input key.
            decision.reason="Hash shuffle co-locates complete matching domains";
        } else {
            decision.implementation=is_window_node(node.kind)?RelationalImplementation::GatherWindowAggregate:
                RelationalImplementation::GatherOuterJoin;
            for(auto &input:decision.inputs)input.distribution=DataDistribution::Gather;
            decision.output.partitioning=OutputPartitioning::Single;
            decision.reason="no proven partition key; complete Gather domain";
        }
    } else if (node.kind == LocalNodeKind::NestedLoopJoin ||
               (node.kind == LocalNodeKind::InnerJoin && !equi_join_keys(*node.predicate))) {
        decision.implementation=RelationalImplementation::BroadcastNestedLoopJoin;
        const unsigned build = strategy == JoinStrategy::Auto &&
            scalar_aggregate(view, node.children[0]) && !scalar_aggregate(view, node.children[1]) ? 0 : 1;
        const unsigned probe = 1 - build;
        decision.inputs[build].distribution=DataDistribution::Broadcast;
        if(single(inputs[probe]))decision.output.partitioning=OutputPartitioning::Single;
        else if(inputs[probe].partitioning==OutputPartitioning::Hash) {
            for(size_t i=0;i<node.expressions.size();++i) {
                const auto &e=node.expressions[i];
                if(e->kind==ExpressionKind::Column && e->relation_id==probe && e->column_id==inputs[probe].key_field) {
                    decision.output.partitioning=OutputPartitioning::Hash;decision.output.key_field=node.schema[i].id;break;
                }
            }
        }
        decision.reason=std::string(build==0?"left scalar aggregate identity broadcast":"right identity broadcast")+
            "; preserve streamed bag coverage; nested loop inner pairs";
    } else if (node.kind == LocalNodeKind::InnerJoin) {
        const auto keys = equi_join_keys(*node.predicate);
        (void)view.resolve(id, *keys->first); (void)view.resolve(id, *keys->second);
        if (strategy == JoinStrategy::BroadcastRight) {
            decision.implementation = RelationalImplementation::BroadcastRightJoin;
            decision.inputs[1].distribution = DataDistribution::Broadcast;
            decision.reason = "explicit right broadcast; preserve probe coverage and full build input";
        } else {
            decision.implementation = RelationalImplementation::HashJoin;
            decision.inputs = {{DataDistribution::Hash, keys->first->column_id},
                               {DataDistribution::Hash, keys->second->column_id}};
            decision.reason = strategy == JoinStrategy::Auto ? "Auto conservative Hash; no cost claim" : "explicit Hash shuffle";
        }
    } else if (node.kind == LocalNodeKind::Aggregate) {
        bool partial = (!node.aggregates.empty() || !node.expressions.empty()) &&
            std::all_of(node.aggregates.begin(),node.aggregates.end(),supports_partial_merge);
        size_t checked_arguments=0;
        for(const auto &aggregate:node.aggregates){
            bool checked=aggregate.argument && expression_requires_acceptance(*aggregate.argument);
            for(const auto &argument:aggregate.arguments)checked|=expression_requires_acceptance(argument);
            checked_arguments+=checked;
        }
        // Acceptance preserves the whole child and appends one scalar per
        // checked aggregate. Retain complete execution if that private schema
        // would exceed the existing width contract.
        if(view.node(node.children[0]).schema.size()+checked_arguments>10000)partial=false;
        decision.implementation = partial ? RelationalImplementation::PartialMergeAggregate : RelationalImplementation::CompleteAggregate;
        if (node.expressions.empty() || (!partial && node.expressions.front()->kind != ExpressionKind::Column)) {
            decision.output.partitioning = OutputPartitioning::Single;
            if (!partial) decision.inputs[0].distribution = DataDistribution::Gather;
            decision.reason = partial ? "global partial/merge with COUNT normalization" : "complete aggregate on gathered groups";
        } else {
            decision.output.partitioning = OutputPartitioning::Hash; decision.output.key_field = node.schema.front().id;
            if (!partial) decision.inputs[0] = {DataDistribution::Hash, node.expressions.front()->column_id};
            decision.reason = partial ? "grouped partial/merge on computed intermediate group key" : "complete groups by first grouping key";
        }
    } else if (node.kind == LocalNodeKind::Sort || node.kind == LocalNodeKind::Limit) {
        decision.implementation = node.kind == LocalNodeKind::Sort ? RelationalImplementation::GlobalSort : RelationalImplementation::GlobalLimit;
        if (!single(inputs[0])) decision.inputs[0].distribution = DataDistribution::Gather;
        decision.output.partitioning = OutputPartitioning::Single;
        // Ordering is established by Sort itself. Do not infer preserved order
        // across arbitrary file/fragment boundaries from a unary operator name.
        if (node.kind == LocalNodeKind::Sort) decision.output.ordering = node.sort_keys;
        decision.reason = single(inputs[0]) ? "global operator on a proven single partition" : "Gather required by global operator";
    } else {
        require(operator_contract(node.kind).scope == OperatorScope::Partition, "missing distribution rule");
        if (inputs.size() == 1) {
            decision.output.partitioning = inputs[0].partitioning;
            decision.output.key_field = inputs[0].key_field;
            if (node.kind == LocalNodeKind::Project && decision.output.partitioning == OutputPartitioning::Hash) {
                decision.output.key_field = projected_field(node, decision.output.key_field);
                if (!decision.output.key_field) decision.output.partitioning = OutputPartitioning::Unknown;
            }
        }
        decision.reason = "partition computation; no inferred global ordering";
    }
    return decision;
}
CostDecisionDiagnostic evaluate_join_candidates(uint32_t node,LocalNodeKind kind,const Expression &predicate,
    const std::array<JoinCostInput,2> &inputs,uint32_t partitions,bool hash_satisfaction) {
    if(!partitions || partitions>10000)throw std::invalid_argument("partition count");
    CostDecisionDiagnostic result;result.node=node;result.scope="join-implementation";result.model="join-transfer-v1";
    for(const auto &input:inputs)result.inputs.push_back({{},input.statistics.rows,input.statistics.logical_bytes,input.statistics.rows_upper_bound,{}});
    const bool inner=kind==LocalNodeKind::InnerJoin;
    if(!inner && kind!=LocalNodeKind::LeftSemiJoin) {result.reason=CostReason::UnsupportedOperator;return result;}
    const auto pair=predicate?equi_join_keys(predicate):std::nullopt;
    if(!pair) {result.reason=CostReason::UnsupportedKeys;return result;}
    result.candidates={{"hash",{},true,false,true},{"broadcast-left",0},{"broadcast-right",1}};
    if(!inner) {result.candidates[1].legal=false;result.candidates[1].reason=CostReason::BuildSide;}
    // As before, both inputs must supply point rows and logical payload before
    // any candidate enters the cost comparison. Hash remains the safe fallback.
    for(uint32_t side=0;side<2;++side) {
        const auto &stats=inputs[side].statistics;
        const auto why=!stats.rows.value?CostReason::MissingRows:stats.rows.kind==StatisticsKind::UpperBound?CostReason::UpperBoundRows:
            !stats.logical_bytes.value?CostReason::MissingLogicalBytes:CostReason::NotCompared;
        if(why!=CostReason::NotCompared) {
            result.reason=why;result.evidence_side=side;
            for(auto &candidate:result.candidates)if(candidate.legal)candidate.reason=why;
            return result;
        }
    }
    const Expression keys[]={pair->first,pair->second};
    long double hash_cost=0;
    for(uint32_t side=0;side<2;++side) {
        const auto &properties=inputs[side].properties;
        result.inputs[side].hash_satisfied=hash_satisfaction && properties.partitioning==OutputPartitioning::Hash && properties.key_field==keys[side]->column_id;
        if(!*result.inputs[side].hash_satisfied)
            hash_cost+=static_cast<long double>(*inputs[side].statistics.logical_bytes.value)*(partitions-1)/partitions;
    }
    result.candidates[0].eligible=true;result.candidates[0].estimated_cost=hash_cost;
    auto selected_cost=hash_cost;size_t selected=0;
    for(uint32_t side=0;side<2;++side) {
        auto &candidate=result.candidates[side+1];const auto &input=inputs[side];const auto &stats=input.statistics;
        if(!inner && side==0) {candidate.legal=false;candidate.reason=CostReason::BuildSide;continue;}
        if(!stats.rows_upper_bound) {candidate.reason=CostReason::MissingRowBound;continue;}
        if(*stats.rows_upper_bound>100000) {candidate.reason=CostReason::RowLimit;continue;}
        if(*stats.logical_bytes.value>8ULL*1024*1024) {candidate.reason=CostReason::PayloadLimit;continue;}
        if(*stats.logical_bytes.value>(64ULL*1024*1024)/partitions) {candidate.reason=CostReason::ReplicationLimit;continue;}
        bool widths=true;
        for(const auto &field:input.schema)if(field.type.kind==TypeKind::Varchar || field.type.kind==TypeKind::Blob) {
            const auto found=stats.columns.find(field.id);
            const bool all_null=found!=stats.columns.end() && stats.rows.kind==StatisticsKind::Exact &&
                found->second.null_count.kind==StatisticsKind::Exact && found->second.null_count.value==stats.rows.value;
            widths &= all_null || (found!=stats.columns.end() && found->second.average_width.value && found->second.average_width.kind==StatisticsKind::Exact);
        }
        if(!widths) {candidate.reason=CostReason::VariableWidth;continue;}
        candidate.eligible=true;candidate.estimated_cost=static_cast<long double>(*stats.logical_bytes.value)*(partitions-1);
        if(*candidate.estimated_cost<selected_cost) {selected_cost=*candidate.estimated_cost;selected=side+1;}
    }
    for(size_t i=0;i<result.candidates.size();++i) {
        auto &candidate=result.candidates[i];candidate.selected=i==selected;
        if(candidate.eligible)candidate.reason=candidate.selected?CostReason::Selected:CostReason::NoStrictSaving;
    }
    result.reason=selected?CostReason::Selected:CostReason::NoStrictSaving;
    return result;
}
RelationalPlanningResult plan_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, RelationalOptimizerOptions optimizer) {
    using namespace typed_lowering;
    require(partitions > 0 && partitions <= 10000, "partition count");
    auto effective_optimizer=optimizer;
    if(strategy!=JoinStrategy::Auto) effective_optimizer.cost_based_reorder=false;
    auto semantic = lower_bound_subquery_consumers(lower_bound_window_semantics(
        lower_bound_aggregate_semantics(plan)));
    semantic = lower_bound_series_semantics(lower_bound_project_sets(lower_bound_uniques(semantic)));
    auto lowered = lower_bound_subqueries_with_demand(lower_bound_slice_semantics(semantic));
    auto optimized = optimize_bound_graph(lower_zero_limit_inputs(finish_semantic_lowering(lower_semantic_demand(lowered.plan,lowered.passthrough_joins,plan.format_version==7))),effective_optimizer,&sources);
    BoundGraphView view(optimized.plan); GraphBuilder builder;builder.graph.optimizations=optimizer.physical;
    const auto statistics = estimate_bound_graph(optimized.plan, sources);
    RelationalPlanningResult result; std::map<uint32_t, uint32_t> datasets;
    std::map<uint32_t,std::optional<TableStatistics>> size_hints;
    std::map<uint32_t, RelationalProperties> properties; std::ostringstream reasons;
    result.rewrites = std::move(optimized.changes); result.identity_aliases = std::move(optimized.aliases);
    result.optimizer_diagnostics = std::move(optimized.diagnostics);
    result.cost_diagnostics = std::move(optimized.cost_diagnostics);
    // Fuse only an exclusively consumed immediate Sort+finite Limit. A Sort
    // that also feeds another consumer must still publish its complete bag.
    std::map<uint32_t,uint32_t> uses,top_k_sorts;
    std::map<uint32_t,uint64_t> top_k_limits;
    for(auto id:view.order())for(auto child:view.node(id).children)++uses[child];
    for(auto id:optimized.plan.graph->shared_roots)uses[id]+=2;
    if(optimizer.enabled && optimizer.top_k && optimizer.top_k_threshold)for(auto id:view.order()){
        const auto &limit=view.node(id);
        if(limit.kind!=LocalNodeKind::Limit || !limit.limit || *limit.limit>uint64_t(INT64_MAX)-limit.offset)continue;
        const auto &sort=view.node(limit.children[0]);const auto k=*limit.limit+limit.offset;
        if(sort.kind==LocalNodeKind::Sort && uses[sort.id]==1 && k<optimizer.top_k_threshold){top_k_sorts.emplace(sort.id,id);top_k_limits.emplace(id,k);}
    }
    // Deferred partition windows must share the global finite consumer's
    // task. Eager Hash publication would evaluate undemanded partitions.
    std::set<uint32_t> finite_partition_windows;
    for(auto id:view.order()){
        const auto &limit=view.node(id);if(limit.kind!=LocalNodeKind::Limit || !limit.limit || !*limit.limit)continue;
        auto child=limit.children[0];
        for(unsigned depth=0;depth<64 && uses[child]==1;++depth){const auto &node=view.node(child);
            if(is_window_node(node.kind)){
                bool deferred=!node.window_offsets.empty() || !node.window_values.empty();
                for(const auto &aggregate:node.aggregates){if(aggregate.argument)deferred|=expression_requires_acceptance(*aggregate.argument);for(const auto &argument:aggregate.arguments)deferred|=expression_requires_acceptance(argument);}
                if(deferred && !node.expressions.empty())finite_partition_windows.insert(child);break;
            }
            if(node.children.size()!=1 || (node.kind!=LocalNodeKind::Project && node.kind!=LocalNodeKind::Sort && node.kind!=LocalNodeKind::Filter))break;
            child=node.children[0];
        }
    }
    std::set<uint32_t> terminal_sorts;
    auto terminal=view.result();
    while(true){
        const auto &candidate=view.node(terminal);
        if(uses[terminal]>1)break;
        if(candidate.kind==LocalNodeKind::Sort){terminal_sorts.insert(terminal);break;}
        if((candidate.kind!=LocalNodeKind::Project && candidate.kind!=LocalNodeKind::Filter) || candidate.children.size()!=1)break;
        terminal=candidate.children[0];
    }
    std::set<uint32_t> fused_sorts;
    reasons << "optimizer_rules=";
    for(const auto &rule:optimizer_rule_settings(optimizer))reasons << rule.first << '=' << (rule.second?"on":"off") << ',';
    reasons << "; ";
    reasons << "projection_normalization=" << (optimizer.enabled && optimizer.projection_normalization ? "on" : "off")
        << "; normalization_rewrites=" << std::count_if(result.rewrites.begin(),result.rewrites.end(),
            [](const auto &rewrite){return rewrite.rule=="normalize_projection";}) << "; ";
    for(const auto &rewrite:result.rewrites) if(!rewrite.detail.empty()) reasons<<rewrite.detail<<"; ";
    reasons << describe_optimizer_diagnostics(result.optimizer_diagnostics) << "; ";
    reasons << "relational rewrites=" << result.rewrites.size() << "; bounded=" << optimized.limit_reached << "; ";
    for (auto id : view.order()) {
        const auto &node = view.node(id); std::vector<RelationalProperties> children;
        if(top_k_sorts.count(id) && !single(properties.at(node.children[0]))){fused_sorts.insert(id);continue;}
        const bool top_k=node.kind==LocalNodeKind::Limit && fused_sorts.count(node.children[0]);
        for (auto child : node.children) children.push_back(properties.at(top_k?view.node(child).children[0]:child));
        RelationalDecision decision;
        if(top_k){
            decision.implementation=RelationalImplementation::GlobalTopK;decision.inputs={{DataDistribution::Gather,0}};
            decision.output.partitioning=OutputPartitioning::Single;decision.output.ordering=view.node(node.children[0]).sort_keys;
            decision.fused_sort=node.children[0];decision.local_top_k=top_k_limits.at(id);
            decision.reason="local TopK="+std::to_string(*decision.local_top_k)+" candidates; Gather then global Sort/Limit; fused sort="+std::to_string(*decision.fused_sort);
        }else decision = select_relational_implementation(view, id, children, strategy);
        if(strategy==JoinStrategy::Auto && optimizer.physical.auto_map_join) {
            size_hints.emplace(id,source_size_hint(view,node,sources,size_hints));
            choose_map_join(node,children,size_hints,partitions,decision);
        }
        const bool join_node=node.kind==LocalNodeKind::InnerJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::NestedLoopJoin ||
            node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin ||
            node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin || node.kind==LocalNodeKind::LeftMarkJoin;
        if(join_node) {
            CostDecisionDiagnostic cost;cost.node=id;cost.scope="join-implementation";cost.model="join-transfer-v1";
            if(strategy!=JoinStrategy::Auto)cost.reason=CostReason::ExplicitStrategy;
            else if(!optimizer.enabled || !optimizer.cost_based_join)cost.reason=CostReason::Disabled;
            else choose_cost_join(view,node,children,statistics,partitions,optimizer.physical.hash_satisfaction,decision,cost);
            cost.rewrite_index=uint32_t(result.rewrites.size());
            record_cost_decision(result.cost_diagnostics,std::move(cost));
        }
        if(!optimizer.physical.single_satisfaction && (node.kind==LocalNodeKind::Sort || node.kind==LocalNodeKind::Limit) && !top_k)
            decision.inputs[0]={DataDistribution::Gather,0};
        uint32_t dataset;
        if (decision.implementation == RelationalImplementation::Source) {
            const auto &relation = view.source(node.input_port); const auto actual = sources.find(relation.table);
            require(actual != sources.end(), "unresolved graph source"); source_matches(relation, actual->second);
            dataset = builder.source(actual->second, node.schema);
            std::ostringstream identity;
            identity << std::quoted(relation.table) << ' ' << bool(actual->second.snapshot);
            if (actual->second.snapshot) {
                const auto &snapshot = *actual->second.snapshot;
                identity << ' ' << std::quoted(snapshot.table_id) << ' ' << snapshot.catalog_revision
                    << ' ' << std::quoted(snapshot.metadata_uri) << ' ' << snapshot.snapshot_id;
            }
            builder.graph.datasets.back().source_identity = identity.str();
        } else if(node.kind==LocalNodeKind::Sort && terminal_sorts.count(id) && optimizer.enabled && optimizer.range_sort && partitions>1 && !single(children[0]) && view.node(node.children[0]).schema.size()<9999){
            dataset=range_sort(builder,datasets.at(node.children[0]),node,partitions,view.graph().operators.version);
            decision.implementation=RelationalImplementation::RangeSort;decision.output={};
            decision.reason="shared min/max bounds; Range Shuffle; partition sort; ordered range delivery";
        } else if(node.kind==LocalNodeKind::GroupingSets && uint64_t(node.grouping_sets.size())*5+builder.graph.datasets.size()+2>10000){
            dataset=builder.apply(fragment(view,node),{{datasets.at(node.children[0]),0,DataDistribution::Gather,0}}).front();
            decision.output.partitioning=OutputPartitioning::Single;decision.inputs={{DataDistribution::Gather,0}};
            decision.reason="complete grouping sets fallback at fixed graph width budget";
        } else if(node.kind==LocalNodeKind::GroupingSets) {
            // Each set has its own complete grouping domain; never hash on a
            // key omitted by a subtotal. Keep repeated sets as repeated bags.
            const auto common_input=datasets.at(node.children[0]);
            const bool share_input=node.grouping_sets.size()>1 && !builder.dataset(common_input).source;
            if(share_input) {
                auto shared=std::find_if(builder.graph.datasets.begin(),builder.graph.datasets.end(),
                    [&](const auto &d){return d.id==common_input;});
                // Multiple grouping domains consume the same evaluated bag.
                // Reuse the existing shared-result boundary for computed input;
                // leave direct fixed sources available for partition-local reads.
                shared->shared_materialization=true;
            }
            std::vector<uint32_t> branches;
            for(const auto &set:node.grouping_sets){
                auto operation=node;operation.grouping_sets={set};
                auto parent=datasets.at(node.children[0]);
                DatasetInput dep{parent,0,DataDistribution::Gather,0};
                if(set.empty() && !node.aggregates.empty() && std::all_of(node.aggregates.begin(),node.aggregates.end(),supports_partial_merge)){
                    size_t checked=0;for(const auto &aggregate:node.aggregates){
                        bool acceptance=aggregate.argument && expression_requires_acceptance(*aggregate.argument);
                        for(const auto &arg:aggregate.arguments)acceptance|=expression_requires_acceptance(arg);
                        checked+=acceptance;
                    }
                    if(builder.dataset(parent).schema.size()+checked<=10000){
                        LocalPlanNode aggregate;aggregate.kind=LocalNodeKind::Aggregate;aggregate.aggregates=node.aggregates;
                        for(size_t i=0;i<node.aggregates.size();++i)aggregate.schema.push_back(node.schema[node.expressions.size()+i]);
                        auto total=partial_aggregate(builder,parent,aggregate,partitions);
                        LocalPlanNode project;project.kind=LocalNodeKind::Project;project.schema=node.schema;
                        for(size_t i=0;i<node.expressions.size();++i)project.expressions.push_back(null_expression(node.schema[i].type));
                        for(const auto &field:aggregate.schema)project.expressions.push_back(column(field));
                        for(size_t i=0;i<node.grouping_functions.size();++i){
                            const auto value=(uint64_t(1)<<node.grouping_functions[i].size())-1;
                            project.expressions.push_back(cast_expression(integer_expression(value),node.schema[node.expressions.size()+node.aggregates.size()+i].type));
                        }
                        branches.push_back(builder.unary(total,std::move(project)));continue;
                    }
                }
                if(!set.empty()){
                    std::vector<Expression> keys;for(auto index:set)keys.push_back(operation.expressions.at(index));
                    const bool composite=keys.size()>1 && builder.dataset(parent).schema.size()<10000 && node.schema.size()<10000;
                    auto expression=composite?scalar_expression("__cspark_partition_hash",keys):keys.front();
                    if(builder.dataset(parent).schema.size()>=10000 && expression->kind!=ExpressionKind::Column){
                        auto direct=std::find_if(keys.begin(),keys.end(),[](const auto &e){return e->kind==ExpressionKind::Column;});
                        expression=direct==keys.end()?Expression{}:*direct;
                    }
                    if(expression){
                    auto key=prepare_key(builder,parent,expression,node.schema);
                    if(composite){
                        operation.grouping_sets[0].push_back(operation.expressions.size());
                        auto field=builder.dataset(parent).schema.back();field.nullable=true;
                        operation.schema.insert(operation.schema.begin()+operation.expressions.size(),field);
                        operation.expressions.push_back(key);
                    }else for(auto index:set)if(operation.expressions[index]==expression)operation.expressions[index]=key;
                    dep={parent,0,DataDistribution::Hash,key->column_id};
                    }
                }
                auto local=physical_fragment(operation,{builder.dataset(parent).schema},view.graph().operators.version);
                auto branch=builder.apply(std::move(local),{dep}).front();
                if(operation.schema!=node.schema){
                    LocalPlanNode project;project.kind=LocalNodeKind::Project;project.schema=node.schema;
                    for(const auto &field:node.schema)project.expressions.push_back(column(field));
                    branch=builder.unary(branch,std::move(project));
                }
                branches.push_back(branch);
            }
            if(branches.size()==1)dataset=branches.front();
            else {
                LocalPlan united;united.version=view.graph().operators.version;
                LocalPlanNode root;root.kind=LocalNodeKind::UnionAll;root.schema=node.schema;
                std::vector<DatasetInput> deps;
                for(uint32_t i=0;i<branches.size();++i){
                    united.inputs.push_back({i,node.schema});LocalPlanNode leaf;leaf.id=i;leaf.input_port=i;leaf.schema=node.schema;
                    united.nodes.push_back(leaf);root.children.push_back(i);deps.push_back({branches[i],i,DataDistribution::Preserve,0});
                }
                root.id=branches.size();united.nodes.push_back(root);united.outputs={{0,root.id,true}};
                dataset=builder.apply(std::move(united),std::move(deps)).front();
            }
            decision.output={};decision.reason=std::string("independent grouping-set Shuffle domains; empty subtotal Gather; bag Union")+
                (share_input?"; shared computed input":"");
        } else if(top_k){
            const auto &sort=view.node(*decision.fused_sort);
            auto local=fragment(view,sort);local.version=std::max<uint32_t>(local.version,24);
            local.nodes.back().kind=LocalNodeKind::LocalTopK;local.nodes.back().limit=*decision.local_top_k;
            const auto candidates=builder.apply(std::move(local),{{datasets.at(sort.children[0]),0,DataDistribution::Preserve,0}}).front();
            auto final=fragment(view,sort);final.version=std::max<uint32_t>(final.version,24);
            auto limit=node;limit.id=2;limit.children={1};final.nodes.push_back(std::move(limit));final.outputs={{0,2,true}};
            dataset=builder.apply(std::move(final),{{candidates,0,DataDistribution::Gather,0}}).front();
        } else if (decision.implementation == RelationalImplementation::PartialMergeAggregate) {
            dataset=partial_aggregate(builder,datasets.at(node.children[0]),node,partitions);
        } else if(finite_partition_windows.count(id)) {
            dataset=builder.apply(fragment(view,node),{{datasets.at(node.children[0]),0,DataDistribution::Gather,0}}).front();
            decision.implementation=RelationalImplementation::GatherWindowAggregate;decision.inputs={{DataDistribution::Gather,0}};decision.output={};decision.output.partitioning=OutputPartitioning::Single;
            decision.reason="complete partition windows with deferred finite-consumer evaluation";
        } else {
            auto physical=node;
            std::vector<uint32_t> parents;for(auto child:node.children)parents.push_back(datasets.at(child));
            const auto width=parents.empty()?0:builder.dataset(parents[0]).schema.size();
            if((is_window_node(node.kind) || node.kind==LocalNodeKind::Aggregate) && !node.expressions.empty() && width<10000 && node.schema.size()<10000){
                auto key=node.expressions.size()>1?scalar_expression("__cspark_partition_hash",node.expressions):node.expressions[0];
                key=prepare_key(builder,parents[0],key,node.schema);
                decision.inputs[0]={DataDistribution::Hash,key->column_id};
                decision.output={};
                if(is_window_node(node.kind)){
                    if(node.expressions.size()>1)physical.expressions.insert(physical.expressions.begin(),key);
                    else physical.expressions[0]=key;
                    decision.implementation=RelationalImplementation::HashWindow;
                    const auto &input=builder.dataset(parents[0]).schema;
                    physical.schema.insert(physical.schema.begin()+width,input.begin()+width,input.end());
                }else if(node.expressions.size()>1){
                    physical.expressions.insert(physical.expressions.begin(),key);
                    physical.schema.insert(physical.schema.begin(),builder.dataset(parents[0]).schema.back());
                }else physical.expressions[0]=key;
                decision.reason="complete keyed domains after typed composite partition-key Project";
            }
            if(node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll ||
               node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll){
                if(width<10000)for(uint32_t side=0;side<2;++side){
                    std::vector<Expression> keys;for(const auto &f:builder.dataset(parents[side]).schema)keys.push_back(column(f));
                    auto key=prepare_key(builder,parents[side],scalar_expression("__cspark_partition_hash",std::move(keys)),node.schema);
                    decision.inputs[side]={DataDistribution::Hash,key->column_id};
                }
                physical.schema=builder.dataset(parents[0]).schema;
            }
            if(node.predicate && decision.inputs.size()==2 && decision.inputs[0].distribution==DataDistribution::Hash && decision.inputs[1].distribution==DataDistribution::Hash){
                std::vector<Expression> left,right;
                std::function<void(const Expression &)> collect=[&](const Expression &e){
                    if(e->kind==ExpressionKind::And){for(const auto &child:e->children)collect(child);}
                    else if(auto keys=equi_join_keys(e)){
                        for(size_t i=0;i<left.size();++i)if(left[i]->column_id==keys->first->column_id && right[i]->column_id==keys->second->column_id)return;
                        left.push_back(local(keys->first));right.push_back(local(keys->second));
                    }
                };
                collect(*node.predicate);
                if(left.size()>1 && builder.dataset(parents[0]).schema.size()<10000 && builder.dataset(parents[1]).schema.size()<10000){
                    auto l=prepare_key(builder,parents[0],scalar_expression("__cspark_partition_hash",left),node.schema);
                    auto r=prepare_key(builder,parents[1],scalar_expression("__cspark_partition_hash",right),node.schema);
                    auto remote=*r;remote.relation_id=1;r=std::make_shared<const BoundExpression>(remote);
                    physical.predicate=boolean_expression(ExpressionKind::And,{comparison_expression("=",l,r),*node.predicate});
                    decision.inputs={{DataDistribution::Hash,l->column_id},{DataDistribution::Hash,r->column_id}};
                    decision.reason="composite equi-key Shuffle with complete original predicate";
                }
            }
            auto requirements=decision.inputs;
            if(decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin &&
                requirements[0].distribution==DataDistribution::Broadcast) {
                // Keep the saved local-plan contract: streamed child first,
                // complete broadcast child second. Logical field IDs/output
                // order stay unchanged; only relation bindings are mirrored.
                std::swap(parents[0],parents[1]);std::swap(requirements[0],requirements[1]);
                const auto mirror=[](const Expression &expression) {
                    return rewrite(expression,[](const BoundExpression &e) {
                        auto result=e;result.relation_id=1-e.relation_id;
                        return std::make_shared<const BoundExpression>(std::move(result));
                    });
                };
                for(auto &expression:physical.expressions)expression=mirror(expression);
                if(physical.predicate)physical.predicate=mirror(*physical.predicate);
            }
            std::vector<DatasetInput> deps;std::vector<Schema> schemas;
            for(uint32_t i=0;i<parents.size();++i){deps.push_back({parents[i],i,requirements[i].distribution,requirements[i].key_field});schemas.push_back(builder.dataset(parents[i]).schema);}
            auto computation=physical_fragment(physical,schemas,view.graph().operators.version);
            if(decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin){
                computation.version=std::max<uint32_t>(computation.version,4);computation.nodes.back().kind=LocalNodeKind::NestedLoopJoin;
            }
            dataset = builder.apply(std::move(computation), std::move(deps)).front();
            if(physical.schema!=node.schema){
                LocalPlanNode project;project.kind=LocalNodeKind::Project;project.schema=node.schema;
                for(const auto &field:node.schema)project.expressions.push_back(column(field));
                dataset=builder.unary(dataset,std::move(project));
            }
        }
        require(builder.dataset(dataset).schema == node.schema, "physical lowering changed relational output Schema");
        RelationalBinding binding; binding.node = id; binding.dataset = dataset; binding.schema = node.schema;
        if (node.kind == LocalNodeKind::Project || node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftMarkJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin) {
            for (size_t i = 0; i < node.expressions.size(); ++i) {
                const auto &e = node.expressions[i];
                if (e->kind == ExpressionKind::Column)
                    binding.input_fields.emplace(node.schema[i].id,
                        RelationalField{node.children.at(e->relation_id), e->column_id});
            }
        }
        if(is_window_node(node.kind) || node.kind==LocalNodeKind::LeftMarkJoin)
            for(const auto &field:view.node(node.children[0]).schema)binding.input_fields.emplace(field.id,RelationalField{node.children[0],field.id});
        for (const auto &f : node.schema) binding.fields.emplace(f.id, f.id);
        properties.emplace(id, decision.output); datasets.emplace(id, dataset);
        binding.statistics = statistics.at(id);
        if (reasons.tellp() < 16000) reasons << "n" << id << ": " << decision.reason << "; statistics "
            << describe_relational_statistics(binding.statistics) << "; ";
        else ++result.omitted_statistics_nodes;
        binding.decision = std::move(decision); result.bindings.push_back(std::move(binding));
    }
    // An omitted complete Sort cannot remain an identity-alias boundary.
    for(auto alias=result.identity_aliases.begin();alias!=result.identity_aliases.end();){
        if(fused_sorts.count(alias->second))alias=result.identity_aliases.erase(alias);else ++alias;
    }
    reasons << "cbo_decisions=" << result.cost_diagnostics.decisions.size() << " cbo_omitted=" << result.cost_diagnostics.omitted << "; ";
    reasons << "statistics_omitted_nodes=" << result.omitted_statistics_nodes << "; ";
    result.graph = builder.finish(datasets.at(view.result())); result.graph.strategy_reason = reasons.str();
    for(auto root:optimized.plan.graph->shared_roots) {
        auto id=datasets.at(root);
        auto found=std::find_if(result.graph.datasets.begin(),result.graph.datasets.end(),[&](const auto &d){return d.id==id;});
        found->shared_materialization=true;
    }
    return result;
}

RelationalCompilation compile_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, ScanPlanningOptions scan, RelationalOptimizerOptions optimizer) {
    auto relational = plan_bound_graph(plan, sources, partitions, strategy, optimizer);
    auto rdds = plan_rdds(relational.graph, partitions, scan);
    auto physical = planning_detail::compile_rdd_boundaries(rdds);
    RelationalCompilation result;
    for (const auto &node : plan.graph->operators.nodes) result.original_logical_nodes.push_back(node.id);
    result.plan = std::move(physical.plan);
    result.bindings = std::move(relational.bindings);
    result.rewrites = std::move(relational.rewrites);
    result.identity_aliases = std::move(relational.identity_aliases);
    result.optimizer_diagnostics = std::move(relational.optimizer_diagnostics);
    result.cost_diagnostics = std::move(relational.cost_diagnostics);
    result.omitted_statistics_nodes = relational.omitted_statistics_nodes;
    std::map<uint32_t, const RDD *> rdd_by_id;
    std::map<uint32_t, const RelationalBinding *> by_dataset;
    for (const auto &rdd : rdds.rdds) {
        rdd_by_id.emplace(rdd.id, &rdd);
        result.rdd_datasets.emplace(rdd.id, rdd.dataset_id);
    }
    const FragmentLookup fragments(result.plan);
    for (const auto &binding : result.bindings) by_dataset.emplace(binding.dataset, &binding);
    for (const auto &boundary : physical.boundaries) {
        const auto &rdd = *rdd_by_id.at(boundary.rdd);
        RelationalFragmentLink link;
        link.rdd = rdd.id; link.dataset = rdd.dataset_id;
        link.stage = boundary.stage; link.task = boundary.task; link.node = boundary.node;
        link.reused_exchange = boundary.reused_exchange;
        const auto found = by_dataset.find(rdd.dataset_id);
        if (found != by_dataset.end()) {
            const auto &binding = *found->second;
            require(binding.schema == rdd.schema, "logical link changed RDD output Schema");
            link.logical_node = binding.node; link.fields = binding.fields;
        }
        const auto &fragment = fragments.fragment(link);
        const auto &node = fragments.node(link);
        require(node.schema == rdd.schema, "logical link changed fragment Schema");
        if (node.kind == LocalNodeKind::Input) link.input_port = node.input_port;
        for (const auto &output : fragment.outputs) if (output.node == link.node) link.output_ports.push_back(output.id);
        result.links.push_back(std::move(link));
    }
    if (std::any_of(result.links.begin(), result.links.end(), [](const auto &link) { return bool(link.reused_exchange); }))
        result.exchange_evidence = std::make_shared<const RDDGraph>(std::move(rdds));
    validate_relational_compilation(result);
    return result;
}

void validate_relational_compilation(const RelationalCompilation &compilation) {
    validate_plan(compilation.plan);
    std::unique_ptr<planning_detail::ExchangeEquivalence> exchange_equivalence;
    if (compilation.exchange_evidence) {
        validate_rdd_graph(*compilation.exchange_evidence);
        exchange_equivalence = std::make_unique<planning_detail::ExchangeEquivalence>(*compilation.exchange_evidence);
    }
    const FragmentLookup fragments(compilation.plan);
    std::map<uint32_t, const RelationalBinding *> bindings, by_dataset;
    for (const auto &binding : compilation.bindings) {
        require(bindings.emplace(binding.node, &binding).second &&
            by_dataset.emplace(binding.dataset, &binding).second, "duplicate relational binding");
        require(binding.fields.size() == binding.schema.size(), "incomplete relational output mapping");
        for (const auto &field : binding.schema)
            require(binding.fields.count(field.id), "missing relational field mapping");
    }
    for (const auto &binding : compilation.bindings) for (const auto &input : binding.input_fields) {
        require(binding.fields.count(input.first), "direct output is not a relational field");
        const auto child = bindings.find(input.second.node);
        require(child != bindings.end() && child->second->fields.count(input.second.field), "invalid direct input identity");
    }
    using Coordinate = std::tuple<uint32_t,uint32_t,uint32_t>;
    std::map<Coordinate, std::vector<const RelationalFragmentLink *>> at_node;
    for (const auto &link : compilation.links) at_node[{link.stage,link.task,link.node}].push_back(&link);
    // Private partition-key Projects may sit between a public relation and
    // its consumer, including across a materialized Stage. Follow only proven
    // identity columns; a different public relation remains a hard boundary.
    // A reused Exchange can cover a private partition-key Project above a
    // public relation. Trace only original ordinal identity columns to that
    // public boundary; another public relation is still a hard fence.
    std::map<uint32_t,const RDD *> evidence_rdds;
    std::map<uint32_t,const RDDOperator *> evidence_producers;
    if (compilation.exchange_evidence) {
        for (const auto &rdd : compilation.exchange_evidence->rdds) evidence_rdds.emplace(rdd.id, &rdd);
        for (const auto &op : compilation.exchange_evidence->operators) for (const auto &output : op.outputs)
            evidence_producers.emplace(output.rdd_id, &op);
    }
    std::function<bool(uint32_t,uint32_t,uint32_t,uint32_t,unsigned)> original_identity;
    original_identity = [&](uint32_t rdd, uint32_t field, uint32_t target, uint32_t expected, unsigned depth) {
        if (depth >= 256 || !evidence_rdds.count(rdd)) return false;
        if (rdd == target) return field == expected;
        if (by_dataset.count(evidence_rdds.at(rdd)->dataset_id)) return false;
        const auto producer = evidence_producers.find(rdd);
        if (producer == evidence_producers.end()) return false;
        const auto &op = *producer->second;
        const auto output = std::find_if(op.outputs.begin(), op.outputs.end(), [&](const auto &o) { return o.rdd_id == rdd; });
        const auto root = std::find_if(op.local_plan.outputs.begin(), op.local_plan.outputs.end(), [&](const auto &o) { return o.id == output->port; });
        std::function<bool(uint32_t,uint32_t,unsigned)> trace;
        trace = [&](uint32_t id, uint32_t f, unsigned d) {
            if (d >= 256) return false;
            const auto n = std::find_if(op.local_plan.nodes.begin(), op.local_plan.nodes.end(), [&](const auto &n) { return n.id == id; });
            if (n == op.local_plan.nodes.end()) return false;
            if (n->kind == LocalNodeKind::Input) {
                const auto input = std::find_if(op.inputs.begin(), op.inputs.end(), [&](const auto &i) { return i.port == n->input_port; });
                return original_identity(input->rdd_id, f, target, expected, d + 1);
            }
            if (n->kind == LocalNodeKind::Filter) return trace(n->children[0], f, d + 1);
            if (n->kind != LocalNodeKind::Project) return false;
            const auto position = std::find_if(n->schema.begin(), n->schema.end(), [&](const auto &column) { return column.id == f; });
            if (position == n->schema.end()) return false;
            const auto &e = n->expressions.at(std::distance(n->schema.begin(), position));
            return e->kind == ExpressionKind::Column && trace(n->children.at(e->relation_id), e->column_id, d + 1);
        };
        return trace(root->node, field, depth + 1);
    };
    std::function<bool(uint32_t,uint32_t,uint32_t,uint32_t,uint32_t,uint32_t,unsigned)> identity_reaches;
    identity_reaches=[&](uint32_t stage_id,uint32_t task_id,uint32_t node_id,uint32_t field,
                        uint32_t logical,uint32_t expected,unsigned depth){
        if(depth>=256)return false;
        const auto links=at_node.find({stage_id,task_id,node_id});
        bool public_boundary=false;
        if(links!=at_node.end())for(const auto *candidate:links->second)if(candidate->reused_exchange) {
            const auto target=bindings.find(logical);
            if(target!=bindings.end() && original_identity(candidate->rdd,field,target->second->dataset,
                target->second->fields.at(expected),0))return true;
        }
        if(links!=at_node.end())for(const auto *candidate:links->second)if(candidate->logical_node){
            public_boundary=true;
            if(*candidate->logical_node==logical && candidate->fields.count(expected) && candidate->fields.at(expected)==field)return true;
        }
        if(public_boundary)return false;
        const auto stage=std::find_if(compilation.plan.stages.begin(),compilation.plan.stages.end(),[&](const auto &s){return s.id==stage_id;});
        const auto task=std::find_if(stage->tasks.begin(),stage->tasks.end(),[&](const auto &t){return t.id==task_id;});
        const auto &fragment=task->local_plan?*task->local_plan:*stage->local_plan;
        const auto node=std::find_if(fragment.nodes.begin(),fragment.nodes.end(),[&](const auto &n){return n.id==node_id;});
        if(node==fragment.nodes.end())return false;
        if(node->kind==LocalNodeKind::Input){
            const auto input=std::find_if(task->input_ports.begin(),task->input_ports.end(),[&](const auto &p){return p.port==node->input_port;});
            if(input==task->input_ports.end() || input->inputs.empty())return false;
            for(auto index:input->inputs){
                const auto &ref=task->inputs.at(index).producer;if(!ref)return false;
                const auto parent=std::find_if(compilation.plan.stages.begin(),compilation.plan.stages.end(),[&](const auto &s){return s.id==ref->stage_id;});
                const auto producer=std::find_if(parent->tasks.begin(),parent->tasks.end(),[&](const auto &t){return t.id==ref->task_id;});
                const auto &plan=producer->local_plan?*producer->local_plan:*parent->local_plan;
                const auto output=std::find_if(plan.outputs.begin(),plan.outputs.end(),[&](const auto &o){return o.id==ref->port;});
                if(output==plan.outputs.end() || !identity_reaches(parent->id,producer->id,output->node,field,logical,expected,depth+1))return false;
            }
            return true;
        }
        if(node->kind==LocalNodeKind::Project){
            auto f=std::find_if(node->schema.begin(),node->schema.end(),[&](const auto &f){return f.id==field;});
            if(f==node->schema.end())return false;
            const auto &e=node->expressions.at(f-node->schema.begin());
            return e->kind==ExpressionKind::Column && identity_reaches(stage_id,task_id,node->children.at(e->relation_id),e->column_id,logical,expected,depth+1);
        }
        if(is_window_node(node->kind) || node->kind==LocalNodeKind::Filter)
            return identity_reaches(stage_id,task_id,node->children[0],field,logical,expected,depth+1);
        return false;
    };
    std::set<std::tuple<uint32_t,uint32_t,uint32_t>> outputs;
    std::map<const LocalPlanNode *, std::map<uint32_t,size_t>> field_positions;
    for (const auto &link : compilation.links) {
        const auto &fragment = fragments.fragment(link);
        const auto &node = fragments.node(link);
        const auto rdd = compilation.rdd_datasets.find(link.rdd);
        require(rdd != compilation.rdd_datasets.end() && rdd->second == link.dataset, "link changes RDD origin");
        require(link.input_port == (node.kind == LocalNodeKind::Input ? std::optional<uint32_t>(node.input_port) : std::nullopt),
            "link input port differs from fragment");
        std::vector<uint32_t> ports;
        for (const auto &output : fragment.outputs) if (output.node == link.node) ports.push_back(output.id);
        require(ports == link.output_ports, "link output ports differ from fragment");
        for (auto port : ports) outputs.emplace(link.stage,link.task,port);
        if (link.reused_exchange) {
            require(bool(compilation.exchange_evidence), "Exchange alias lacks equivalence evidence");
            const auto &graph = *compilation.exchange_evidence;
            const auto requested = std::find_if(graph.exchanges.begin(), graph.exchanges.end(), [&](const auto &e) { return e.id == link.reused_exchange->first; });
            const auto canonical = std::find_if(graph.exchanges.begin(), graph.exchanges.end(), [&](const auto &e) { return e.id == link.reused_exchange->second; });
            require(requested != graph.exchanges.end() && canonical != graph.exchanges.end() && requested->rdd_id == link.rdd,
                "Exchange alias changes requested producer");
            const auto key = exchange_equivalence->key(*requested, true);
            require(canonical->buckets >= requested->buckets && canonical->buckets % requested->buckets == 0, "Exchange alias incompatible bucket counts");
            require(key && key == exchange_equivalence->key(*canonical, true), "Exchange alias production/distribution differs");
            const auto original = std::find_if(graph.rdds.begin(), graph.rdds.end(), [&](const auto &r) { return r.id == requested->rdd_id; });
            require(original != graph.rdds.end() && original->schema == node.schema, "Exchange alias requested Schema differs");
            const auto source = std::find_if(graph.rdds.begin(), graph.rdds.end(), [&](const auto &r) { return r.id == canonical->rdd_id; });
            const bool project = node.kind == LocalNodeKind::Project;
            require(source != graph.rdds.end() && (node.kind == LocalNodeKind::Input ||
                (project && node.children.size() == 1 && node.expressions.size() == source->schema.size())) &&
                node.schema.size() == source->schema.size(), "Exchange alias shape differs");
            const auto raw_id = project ? node.children[0] : node.id;
            const auto raw = std::find_if(fragment.nodes.begin(), fragment.nodes.end(), [&](const auto &n) { return n.id == raw_id; });
            require(raw != fragment.nodes.end() && raw->kind == LocalNodeKind::Input && raw->schema == source->schema,
                "Exchange alias input Schema differs");
            const auto stage = std::find_if(compilation.plan.stages.begin(), compilation.plan.stages.end(), [&](const auto &s) { return s.id == link.stage; });
            const auto task = std::find_if(stage->tasks.begin(), stage->tasks.end(), [&](const auto &t) { return t.id == link.task; });
            const auto read = std::find_if(task->input_ports.begin(), task->input_ports.end(), [&](const auto &p) { return p.port == raw->input_port; });
            require(read != task->input_ports.end() && read->exchange == canonical->id &&
                ((canonical->kind == ExchangeKind::Hash && read->kind == PartitionReadKind::Shuffle) ||
                 (canonical->kind == ExchangeKind::Broadcast && read->kind == PartitionReadKind::Broadcast) ||
                 (canonical->kind == ExchangeKind::Gather && read->kind == PartitionReadKind::Gather)), "Exchange alias read contract differs");
            if (project) for (size_t i = 0; i < source->schema.size(); ++i) {
                const auto &e = node.expressions[i]; const auto &f = source->schema[i];
                require(e->kind == ExpressionKind::Column && e->relation_id == 0 && e->column_id == f.id &&
                    e->type == f.type && e->nullable == f.nullable && node.schema[i].type == f.type && node.schema[i].nullable == f.nullable,
                    "Exchange alias changes positional field identity");
            }
        }
        if (!link.logical_node) {
            require(link.fields.empty() && !by_dataset.count(link.dataset), "intermediate output claims or loses logical fields");
            continue;
        }
        const auto found = bindings.find(*link.logical_node);
        require(found != bindings.end(), "link refers to missing logical node");
        const auto &binding = *found->second;
        require(binding.dataset == link.dataset && binding.fields == link.fields, "link changes output field identity");
        require(binding.schema == node.schema, "link changes output Schema");
        if (link.reused_exchange) continue;
        // Reads retain boundary identity; their computation is in the producer.
        if (node.kind == LocalNodeKind::Input) continue;
        if (node.kind == LocalNodeKind::UnionAll && !binding.input_fields.empty()) {
            // Narrow grouping may concatenate several partition-local copies of
            // the same relational output, rather than execute the operator here.
            for (auto child_node : node.children) {
                const auto child = at_node.find({link.stage,link.task,child_node});
                require(child != at_node.end() && std::any_of(child->second.begin(),child->second.end(),
                    [&](const auto *c) { return c->logical_node == link.logical_node && c->fields == link.fields; }),
                    "combined boundary changes logical output identity");
            }
            continue;
        }
        // A fused Join and Project can have same-typed columns from opposite
        // sides. Verify actual expression coordinates, not Schema equality alone.
        if (!binding.input_fields.empty() && !field_positions.count(&node)) {
            auto &positions = field_positions[&node];
            for (size_t i = 0; i < node.schema.size(); ++i) positions.emplace(node.schema[i].id,i);
        }
        for (const auto &input : binding.input_fields) {
            require(node.kind == LocalNodeKind::Project || node.kind == LocalNodeKind::InnerJoin || node.kind == LocalNodeKind::NestedLoopJoin || node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::LeftMarkJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin || node.kind==LocalNodeKind::RightAntiJoin || is_window_node(node.kind),
                "direct identity attached to non-projecting boundary");
            const auto &positions = field_positions.at(&node);
            const auto field = positions.find(link.fields.at(input.first));
            require(field != positions.end(), "direct field missing from fragment");
            const auto expression = (is_window_node(node.kind) || node.kind==LocalNodeKind::LeftMarkJoin)?typed_lowering::column(node.schema.at(field->second)):node.expressions.at(field->second);
            require(expression->kind == ExpressionKind::Column && expression->relation_id < node.children.size(),
                "direct field became a computed expression");
            const auto expected = bindings.at(input.second.node)->fields.at(input.second.field);
            require(expression->column_id == expected && identity_reaches(link.stage,link.task,
                node.children[expression->relation_id],expression->column_id,input.second.node,input.second.field,0),
                "direct field changed logical input identity");
        }
    }
    for (const auto &stage : compilation.plan.stages) for (const auto &task : stage.tasks) {
        const auto &fragment = task.local_plan ? *task.local_plan : *stage.local_plan;
        for (const auto &output : fragment.outputs)
            require(outputs.count({stage.id,task.id,output.id}), "missing Stage output boundary");
    }
}
} // namespace cspark
