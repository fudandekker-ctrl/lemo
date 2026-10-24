#include "cspark/master/relational_planning.hpp"
#include "bound_aggregation.hpp"
#include "graph_builder.hpp"
#include <sstream>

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
    } else if (node.kind == LocalNodeKind::InnerJoin) {
        const auto keys = equi_join_keys(*node.predicate);
        require(bool(keys), "Join requires a cross-input equi key");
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
        const bool partial = node.expressions.size() <= 1 && !node.aggregates.empty();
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
    reasons << "relational rewrites=" << result.rewrites.size() << "; bounded=" << optimized.limit_reached << "; ";
    for (auto id : view.order()) {
        const auto &node = view.node(id); std::vector<RelationalProperties> children;
        for (auto child : node.children) children.push_back(properties.at(child));
        auto decision = select_relational_implementation(view, id, children, strategy);
        uint32_t dataset;
        if (decision.implementation == RelationalImplementation::Source) {
            const auto &relation = view.source(node.input_port); const auto actual = sources.find(relation.table);
            require(actual != sources.end(), "unresolved graph source"); source_matches(relation, actual->second);
            dataset = builder.source(actual->second, node.schema);
        } else if (decision.implementation == RelationalImplementation::PartialMergeAggregate) {
            AggregateQuery query; const auto groups = node.expressions.size();
            if (groups) query.group = AggregateGroup{node.schema[0], node.expressions[0]};
            for (size_t i = 0; i < node.aggregates.size(); ++i)
                query.aggregates.push_back({node.aggregates[i].kind, node.schema[groups + i], node.aggregates[i].argument});
            query.output_schema = node.schema; for (const auto &f : node.schema) query.outputs.push_back(column(f));
            dataset = append_aggregation(builder, datasets.at(node.children[0]), query, partitions);
        } else {
            std::vector<DatasetInput> deps;
            for (uint32_t i = 0; i < node.children.size(); ++i)
                deps.push_back({datasets.at(node.children[i]), i, decision.inputs[i].distribution, decision.inputs[i].key_field});
            dataset = builder.apply(fragment(view, node), std::move(deps)).front();
        }
        require(builder.dataset(dataset).schema == node.schema, "physical lowering changed relational output Schema");
        RelationalBinding binding; binding.node = id; binding.dataset = dataset;
        for (const auto &f : node.schema) binding.fields.emplace(f.id, f.id);
        properties.emplace(id, decision.output); datasets.emplace(id, dataset);
        if (reasons.tellp() < 16000) reasons << "n" << id << ": " << decision.reason << "; ";
        binding.decision = std::move(decision); result.bindings.push_back(std::move(binding));
    }
    result.graph = builder.finish(datasets.at(view.result())); result.graph.strategy_reason = reasons.str();
    return result;
}
} // namespace cspark
