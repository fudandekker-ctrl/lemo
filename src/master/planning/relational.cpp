#include "cspark/master/relational_planning.hpp"
#include "bound_aggregation.hpp"
#include "graph_builder.hpp"
#include "fragment_boundaries.hpp"
#include <sstream>
#include <algorithm>
#include <set>
#include <tuple>

namespace cspark {
namespace {
using namespace typed_lowering;
bool single(const RelationalProperties &properties) {
    return properties.partitioning == OutputPartitioning::Single;
}
uint32_t projected_field(const LocalPlanNode &node, uint32_t input_field) {
    for (size_t i = 0; i < node.expressions.size(); ++i) {
        const auto &e = node.expressions[i];
        if (e->kind == ExpressionKind::Column && e->relation_id == 0 && e->column_id == input_field)
            return node.schema[i].id;
    }
    return 0;
}
LocalPlan fragment(const BoundGraphView &view, const LocalPlanNode &node) {
    LocalPlan result; result.version = view.graph().operators.version;
    for (uint32_t i = 0; i < node.children.size(); ++i) {
        const auto &schema = view.node(node.children[i]).schema;
        result.inputs.push_back({i, schema});
        LocalPlanNode leaf; leaf.id = i; leaf.input_port = i; leaf.schema = schema;
        result.nodes.push_back(std::move(leaf));
    }
    auto operation = node; operation.id = result.nodes.size(); operation.children.clear(); operation.input_port = 0;
    for (uint32_t i = 0; i < node.children.size(); ++i) operation.children.push_back(i);
    result.nodes.push_back(std::move(operation)); result.outputs = {{0, result.nodes.back().id, true}};
    validate_local_plan(result);
    return result;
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
    } else if(node.kind==LocalNodeKind::Empty) {
        decision.implementation=RelationalImplementation::Partition;decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="typed empty relation; no source dependency and one logical partition";
    } else if(node.kind==LocalNodeKind::ScalarSubquery || node.kind==LocalNodeKind::GroupingSets){
        decision.implementation=RelationalImplementation::CompleteAggregate;
        decision.inputs={{DataDistribution::Gather,0}};decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="explicit complete grouping sets, subtotal identity and empty total";
    } else if(is_window_node(node.kind)){
        decision.implementation=RelationalImplementation::GatherWindowAggregate;
        decision.inputs={{DataDistribution::Gather,0}};decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="whole logical partitions; retain each input row; task-local window";
    } else if(node.kind==LocalNodeKind::Intersect || node.kind==LocalNodeKind::IntersectAll || node.kind==LocalNodeKind::Except || node.kind==LocalNodeKind::ExceptAll){
        decision.implementation=RelationalImplementation::GatherSetOperation;
        decision.inputs={{DataDistribution::Gather,0},{DataDistribution::Gather,0}};
        decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="complete row multiplicities and NULL-equal set domain";
    } else if(node.kind==LocalNodeKind::LeftJoin || node.kind==LocalNodeKind::LeftMarkJoin || node.kind==LocalNodeKind::LeftSemiJoin || node.kind==LocalNodeKind::LeftAntiJoin){
        decision.implementation=RelationalImplementation::BroadcastLeftJoin;
        decision.inputs[1].distribution=DataDistribution::Broadcast;
        if(single(inputs[0]))decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="left preservation; complete right Broadcast; task-local outer matching";
    } else if(node.kind==LocalNodeKind::RightJoin || node.kind==LocalNodeKind::FullJoin || node.kind==LocalNodeKind::RightAntiJoin){
        decision.implementation=RelationalImplementation::GatherOuterJoin;
        decision.inputs={{DataDistribution::Gather,0},{DataDistribution::Gather,0}};
        decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="complete outer matching domain; unmatched rows emitted once";
    } else if (node.kind == LocalNodeKind::NestedLoopJoin ||
               (node.kind == LocalNodeKind::InnerJoin && !equi_join_keys(*node.predicate))) {
        decision.implementation=RelationalImplementation::BroadcastNestedLoopJoin;
        decision.inputs[1].distribution=DataDistribution::Broadcast;
        if(single(inputs[0]))decision.output.partitioning=OutputPartitioning::Single;
        decision.reason="right identity broadcast; streamed bag coverage; nested loop inner pairs";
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
RelationalPlanningResult plan_bound_graph(const BoundPlan &plan, const TableCatalog &sources,
    uint32_t partitions, JoinStrategy strategy, RelationalOptimizerOptions optimizer) {
    using namespace typed_lowering;
    require(partitions > 0 && partitions <= 10000, "partition count");
    auto optimized = optimize_bound_graph(plan, optimizer);
    BoundGraphView view(optimized.plan); GraphBuilder builder;
    RelationalPlanningResult result; std::map<uint32_t, uint32_t> datasets;
    std::map<uint32_t, RelationalProperties> properties; std::ostringstream reasons;
    result.rewrites = std::move(optimized.changes); result.identity_aliases = std::move(optimized.aliases);
    // Fuse only an exclusively consumed immediate Sort+finite Limit. A Sort
    // that also feeds another consumer must still publish its complete bag.
    std::map<uint32_t,uint32_t> uses,top_k_sorts;
    std::map<uint32_t,uint64_t> top_k_limits;
    for(auto id:view.order())for(auto child:view.node(id).children)++uses[child];
    for(auto id:optimized.plan.graph->shared_roots)uses[id]+=2;
    if(optimizer.enabled && optimizer.top_k_threshold)for(auto id:view.order()){
        const auto &limit=view.node(id);
        if(limit.kind!=LocalNodeKind::Limit || !limit.limit || *limit.limit>uint64_t(INT64_MAX)-limit.offset)continue;
        const auto &sort=view.node(limit.children[0]);const auto k=*limit.limit+limit.offset;
        if(sort.kind==LocalNodeKind::Sort && uses[sort.id]==1 && k<optimizer.top_k_threshold){top_k_sorts.emplace(sort.id,id);top_k_limits.emplace(id,k);}
    }
    std::set<uint32_t> fused_sorts;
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
        uint32_t dataset;
        if (decision.implementation == RelationalImplementation::Source) {
            const auto &relation = view.source(node.input_port); const auto actual = sources.find(relation.table);
            require(actual != sources.end(), "unresolved graph source"); source_matches(relation, actual->second);
            dataset = builder.source(actual->second, node.schema);
        } else if(top_k){
            const auto &sort=view.node(*decision.fused_sort);
            auto local=fragment(view,sort);local.version=std::max<uint32_t>(local.version,24);
            local.nodes.back().kind=LocalNodeKind::LocalTopK;local.nodes.back().limit=*decision.local_top_k;
            const auto candidates=builder.apply(std::move(local),{{datasets.at(sort.children[0]),0,DataDistribution::Preserve,0}}).front();
            auto final=fragment(view,sort);final.version=std::max<uint32_t>(final.version,24);
            auto limit=node;limit.id=2;limit.children={1};final.nodes.push_back(std::move(limit));final.outputs={{0,2,true}};
            dataset=builder.apply(std::move(final),{{candidates,0,DataDistribution::Gather,0}}).front();
        } else if (decision.implementation == RelationalImplementation::PartialMergeAggregate) {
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
            dataset = append_aggregation(builder, datasets.at(node.children[0]), query, partitions);
        } else {
            std::vector<DatasetInput> deps;
            for (uint32_t i = 0; i < node.children.size(); ++i)
                deps.push_back({datasets.at(node.children[i]), i, decision.inputs[i].distribution, decision.inputs[i].key_field});
            auto computation=fragment(view,node);
            if(decision.implementation==RelationalImplementation::BroadcastNestedLoopJoin){
                computation.version=std::max<uint32_t>(computation.version,4);computation.nodes.back().kind=LocalNodeKind::NestedLoopJoin;
            }
            dataset = builder.apply(std::move(computation), std::move(deps)).front();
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
        if (reasons.tellp() < 16000) reasons << "n" << id << ": " << decision.reason << "; ";
        binding.decision = std::move(decision); result.bindings.push_back(std::move(binding));
    }
    // An omitted complete Sort cannot remain an identity-alias boundary.
    for(auto alias=result.identity_aliases.begin();alias!=result.identity_aliases.end();){
        if(fused_sorts.count(alias->second))alias=result.identity_aliases.erase(alias);else ++alias;
    }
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
    const auto rdds = plan_rdds(relational.graph, partitions, scan);
    auto physical = planning_detail::compile_rdd_boundaries(rdds);
    RelationalCompilation result;
    result.plan = std::move(physical.plan);
    result.bindings = std::move(relational.bindings);
    result.rewrites = std::move(relational.rewrites);
    result.identity_aliases = std::move(relational.identity_aliases);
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
    validate_relational_compilation(result);
    return result;
}

void validate_relational_compilation(const RelationalCompilation &compilation) {
    validate_plan(compilation.plan);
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
        if (!link.logical_node) {
            require(link.fields.empty() && !by_dataset.count(link.dataset), "intermediate output claims or loses logical fields");
            continue;
        }
        const auto found = bindings.find(*link.logical_node);
        require(found != bindings.end(), "link refers to missing logical node");
        const auto &binding = *found->second;
        require(binding.dataset == link.dataset && binding.fields == link.fields, "link changes output field identity");
        require(binding.schema == node.schema, "link changes output Schema");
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
            const auto child = at_node.find({link.stage,link.task,node.children[expression->relation_id]});
            require(child != at_node.end(), "direct field has no child boundary");
            const auto expected = bindings.at(input.second.node)->fields.at(input.second.field);
            require(expression->column_id == expected && std::any_of(child->second.begin(),child->second.end(),
                [&](const auto *c) { return c->logical_node == input.second.node && c->fields.count(input.second.field) &&
                    c->fields.at(input.second.field) == expression->column_id; }), "direct field changed logical input identity");
        }
    }
    for (const auto &stage : compilation.plan.stages) for (const auto &task : stage.tasks) {
        const auto &fragment = task.local_plan ? *task.local_plan : *stage.local_plan;
        for (const auto &output : fragment.outputs)
            require(outputs.count({stage.id,task.id,output.id}), "missing Stage output boundary");
    }
}
} // namespace cspark
