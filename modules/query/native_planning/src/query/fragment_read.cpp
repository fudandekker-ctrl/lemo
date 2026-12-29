#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "lemo/plan/capacity.hpp"
#include "../shared/fixed_source.hpp"
#include "query_internal.hpp"

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
#include <duckdb/main/relation.hpp>
#include <duckdb/optimizer/column_binding_replacer.hpp>
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/planner.hpp>
#include <algorithm>
#include <set>
#include <stdexcept>

namespace lemo {
namespace {
namespace d = duckdb;
namespace p = physical;

void require(bool condition, const char *reason) {
    if (!condition) throw std::invalid_argument(std::string("fragment read: ") + reason);
}

void check_block(const NativeQueryBlock &block) {
    require(block.kind == NativeQueryKind::Select && !block.is_cte_definition() &&
        !block.project_set && block.windows.empty() && !block.distinct && block.distinct_on.empty() &&
        block.grouping_sets.empty() && block.order.empty() && !block.has_slice && !block.with_ties &&
        block.subqueries.empty(), "expected projection, filter or ordinary aggregation");
}

void check_read(const NativeQuery &query) {
    validate_native_query(query);
    require(!query.native_analysis_only && query.relational &&
        (query.native_blocks.size() == 1 || query.native_blocks.size() == 2) &&
        query.native_root == query.native_blocks.size(), "expected an executable read");
    const auto &block = query.native_blocks.front();
    check_block(block);
    require((block.inputs.size() == 1 || block.inputs.size() == 2) &&
        query.relational->relations.size() == block.inputs.size(), "expected fixed inputs");
    if (query.native_blocks.size() == 2) {
        const auto &outer = query.native_blocks.back();
        check_block(outer);
        require(block.inputs.size() == 2 && !block.aggregation && outer.aggregation && !outer.groups.empty() &&
            outer.inputs.size() == 1 && outer.inputs.front().query == 1 && !outer.inputs.front().sample &&
            outer.inputs.front().schema == block.output_schema, "expected grouped read of a join");
    }
    std::set<uint32_t> ports;
    for (const auto &input : block.inputs)
        require(input.source && !input.sample && ports.insert(input.source).second, "expected distinct fixed ports");
    if (ports.size() == 2) {
        const auto &join = block.joins.at(block.join_root - 1);
        require(join.kind == NativeJoinKind::Inner && join.left && join.right, "expected an inner join");
    }
}

struct OptimizedRead {
    NativeLogicalPlan logical;
    d::shared_ptr<d::Binder> binder;
};

OptimizedRead optimize(d::Connection &connection, d::unique_ptr<d::QueryNode> node) {
    OptimizedRead read;
    auto &plan = read.logical;
    plan.binding_environment = capture_native_binding_environment(connection);
    auto statement = d::make_uniq<d::SelectStatement>();
    statement->node = std::move(node);
    connection.context->RunFunctionInTransaction([&] {
        d::Planner planner(*connection.context);
        planner.CreatePlan(std::move(statement));
        require(planner.properties.bound_all_parameters && planner.plan, "unresolved query parameters");
        planner.Optimize();
        planner.plan->ResolveOperatorTypes();
        plan.root = std::move(planner.plan);
        plan.types = std::move(planner.types);
        plan.names = std::move(planner.names);
        read.binder = std::move(planner.binder);
    });
    validate_native_binding_environment(connection, plan.binding_environment);
    return read;
}

NativeTaskFragment encode_template(d::Connection &connection, NativeLogicalPlan &plan,
        std::vector<NativeTaskSource> sources, StorageSchema output,
        std::optional<NativeBroadcastJoin> broadcast = {}) {
    std::vector<NativeFragmentSource> inputs;
    for (const auto &source : sources) inputs.push_back(native_source_definition(source));
    validate_native_fragment_inputs(connection, plan, inputs);
    auto fragment = broadcast
        ? serialize_native_map_fragment(connection, plan, broadcast->probe_port, {broadcast->build_port})
        : serialize_native_fragment(connection, plan);
    return native_task_fragment(std::move(fragment), std::move(sources), std::move(output));
}

std::vector<PlanTask> source_tasks(const TableDefinition &table, uint32_t port) {
    const auto ranges = native_query_detail::fixed_source_ranges(table, table.schema);
    const p::SourcePartitionDomain domain(ranges, table.empty_source);
    const auto splits = p::fixed_source_domain_partitions(domain);
    p::validate_source_domain_partitions(domain, splits);
    std::vector<PlanTask> tasks;
    for (const auto &split : splits) {
        PlanTask task;
        task.id = split.id;
        p::append_fixed_source_inputs(task.inputs, task.input_ports, domain, split, table.parquet_read_schema, port);
        task.output_ports.emplace_back();
        tasks.push_back(std::move(task));
    }
    return tasks;
}

PlanStage writer(d::Connection &connection, const NativeTaskSource &source,
        uint32_t stage_id, std::vector<PlanTask> tasks) {
    PlanStage stage;
    stage.id = stage_id;
    auto read = optimize(connection, connection.TableFunction(native_source_function(source.port))->GetQueryNode());
    stage.native_fragment = encode_template(connection, read.logical, {source}, source.schema);
    require(stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
        "exchange producer is not row-local");
    stage.tasks = std::move(tasks);
    return stage;
}

void hash_output(PlanStage &stage, const NativePartitionContract &contract, uint32_t port, uint32_t buckets) {
    std::vector<uint32_t> keys;
    for (const auto &key : contract.keys)
        if (key.port == port) keys.push_back(key.field);
    require(!keys.empty(), "missing hash key for source");
    stage.exchanges.emplace_back(stage.id + 1, 0, ExchangeKind::Hash, buckets, 0, keys);
    for (auto &task : stage.tasks) task.output_ports.front() = {0, OutputLayout::Hash, buckets, 0, 0, keys};
}

// One input slot describes a full mapper interval, including empty blocks.
void read_bucket(PlanTask &task, const PlanStage &producer, uint32_t port, PartitionReadKind kind, uint32_t bucket) {
    const auto &exchange = producer.exchanges.front();
    const auto slot = static_cast<uint32_t>(task.inputs.size());
    PlanInput input;
    input.producer = ProducerPartition{producer.id, producer.tasks.front().id, bucket, exchange.port};
    input.shuffle = SharedShuffleRead{0, static_cast<uint32_t>(producer.tasks.size()), bucket + 1};
    task.inputs.push_back(std::move(input));
    task.input_ports.push_back({port, {slot}, kind, exchange.id});
}

void append_complete(PlanTask &task, PlanTask other) {
    auto &port = other.input_ports.front();
    for (auto &index : port.inputs) index += static_cast<uint32_t>(task.inputs.size());
    for (auto &input : other.inputs) task.inputs.push_back(std::move(input));
    task.input_ports.push_back(std::move(port));
}

// Follow only row-local wrappers. The proof checks the actual join equality
// and group bindings through projections, not the original query block shape.
d::LogicalOperator *group_boundary(d::LogicalOperator &root, bool broadcast) {
    using O = d::LogicalOperatorType;
    auto *op = &root;
    while ((op->type == O::LOGICAL_PROJECTION || op->type == O::LOGICAL_FILTER) && op->children.size() == 1)
        op = op->children.front().get();
    if (op->type != O::LOGICAL_AGGREGATE_AND_GROUP_BY || op->children.size() != 1) return nullptr;
    // A broadcast probe has no join-key partition guarantee.
    if (!broadcast && native_partitioned_group_key(*op, 1)) return nullptr;
    const auto demand = native_distribution_requirements(*op, 1).front().children.front();
    require(demand.kind == NativeDistributionKind::Hash && demand.key_field,
        "join aggregate requires a routable grouping key");
    return op;
}

NativeTaskSource intermediate(const std::vector<NativeTaskSource> &sources, d::LogicalOperator &child) {
    uint32_t port = 1;
    while (std::any_of(sources.begin(), sources.end(),
            [&](const auto &source) { return source.port == port; })) ++port;
    return {port, "join_result", native_intermediate_schema(child.types)};
}

// Move the original subtree into the producer. Bind only its replacement
// scan in the same table-index namespace and keep the aggregate untouched.
NativeLogicalPlan detach_input(d::Connection &connection, OptimizedRead &read,
        d::LogicalOperator &aggregate, const NativeTaskSource &source) {
    register_native_fragment_source(connection, native_source_definition(source));
    auto scan = connection.TableFunction(native_source_function(source.port))->GetQueryNode();
    NativeLogicalPlan producer;
    producer.binding_environment = read.logical.binding_environment;
    auto &child = aggregate.children.front();
    producer.types = child->types;
    for (const auto &field : source.schema) producer.names.emplace_back(field.name);
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context, read.binder.get());
        auto bound = binder->Bind(*scan);
        bound.plan->ResolveOperatorTypes();
        require(bound.plan->types.size() == producer.types.size(), "exchange input width changed");
        for (size_t i = 0; i < producer.types.size(); ++i)
            require(bound.plan->types[i].EqualsIncludingCollation(producer.types[i]), "exchange input type changed");
        d::ColumnBindingReplacer replacer;
        replacer.AddReplacements(child->GetColumnBindings(), bound.plan->GetColumnBindings());
        producer.root = std::move(child);
        child = std::move(bound.plan);
        replacer.VisitOperatorBindings(aggregate);
        read.logical.root->ResolveOperatorTypes();
    });
    return producer;
}

void append_group(ExecutionPlan &plan, NativeTaskFragment fragment, uint32_t buckets) {
    auto &join = plan.stages.back();
    PlanStage group;
    group.id = join.id + 1;
    group.native_fragment = std::move(fragment);
    const auto &source = group.native_fragment->sources.front();
    const auto &contract = group.native_fragment->partitioning;
    require(contract.scope == NativePartitionScope::HashAggregate, "missing downstream grouping proof");
    hash_output(join, contract, source.port, buckets);
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task;
        task.id = bucket;
        task.output_ports.emplace_back();
        read_bucket(task, join, source.port, PartitionReadKind::Shuffle, bucket);
        group.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(group));
}
} // namespace

ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
        NativePlanningRuntime &runtime, uint32_t shuffle_buckets, JoinStrategy strategy) {
    check_read(query);
    require(shuffle_buckets && fits_plan_partition_limit(shuffle_buckets), "invalid shuffle bucket count");
    d::Connection connection(runtime.database());
    configure_native_query_dialect(connection, query);
    auto sources = native_query_detail::bind_sources(connection, query, fixed);
    const auto &block = query.native_blocks.front();
    require(strategy == JoinStrategy::Auto || (sources.size() == 2 &&
        (strategy == JoinStrategy::Shuffle || strategy == JoinStrategy::BroadcastRight)), "invalid join strategy");
    std::optional<NativeBroadcastJoin> broadcast;
    if (strategy == JoinStrategy::BroadcastRight) {
        const auto &join = block.joins.at(block.join_root - 1);
        const auto port = [&](uint32_t child) {
            return block.inputs.at(block.joins.at(child - 1).source - 1).source;
        };
        broadcast = NativeBroadcastJoin{port(join.right), port(join.left)};
    }

    ExecutionPlan plan;
    std::vector<std::vector<PlanTask>> splits;
    std::set<std::string> seen;
    for (const auto &source : sources) {
        const auto &table = fixed.at(source.identity);
        if (table.snapshot && seen.insert(source.identity).second) plan.snapshots.push_back(*table.snapshot);
        splits.push_back(source_tasks(table, source.port));
    }
    PlanStage result;

    const bool complete = std::all_of(splits.begin(), splits.end(), [](const auto &tasks) { return tasks.size() == 1; });
    auto read = optimize(connection, native_query_detail::build_query(connection, query));
    auto output = scalar_storage_schema(query.native_blocks.back().output_schema);
    std::optional<NativeTaskFragment> group;
    const bool distributed_join = sources.size() == 2 && (!complete || strategy != JoinStrategy::Auto);
    auto *boundary = distributed_join ? group_boundary(*read.logical.root, broadcast.has_value()) : nullptr;
    if (boundary) {
        const auto source = intermediate(sources, *boundary->children.front());
        auto producer = detach_input(connection, read, *boundary, source);
        result.native_fragment = encode_template(connection, producer, sources, source.schema, broadcast);
        group = encode_template(connection, read.logical, {source}, std::move(output));
    } else {
        result.native_fragment = encode_template(connection, read.logical, sources, std::move(output), broadcast);
    }
    const auto &contract = result.native_fragment->partitioning;
    if (broadcast) {
        const size_t build = sources.front().port == broadcast->build_port ? 0 : 1;
        auto stage = writer(connection, sources[build], 0, std::move(splits[build]));
        stage.exchanges.emplace_back(1, 0, ExchangeKind::Broadcast, 1, 0);
        result.tasks = std::move(splits[1 - build]);
        for (auto &task : result.tasks)
            read_bucket(task, stage, broadcast->build_port, PartitionReadKind::Broadcast, 0);
        plan.stages.push_back(std::move(stage));
    } else if (strategy == JoinStrategy::Auto &&
            (complete || (sources.size() == 1 && contract.scope == NativePartitionScope::RowLocal))) {
        result.tasks = std::move(splits.front());
        if (sources.size() == 2) append_complete(result.tasks.front(), std::move(splits.back().front()));
    } else {
        require(sources.size() == 1 ? contract.scope == NativePartitionScope::HashAggregate :
            contract.scope == NativePartitionScope::HashJoin || contract.scope == NativePartitionScope::HashJoinAggregate,
            "multiple source tasks require a distribution proof");
        for (uint32_t i = 0; i < sources.size(); ++i) {
            auto stage = writer(connection, sources[i], i, std::move(splits[i]));
            hash_output(stage, contract, sources[i].port, shuffle_buckets);
            plan.stages.push_back(std::move(stage));
        }
        for (uint32_t bucket = 0; bucket < shuffle_buckets; ++bucket) {
            PlanTask task;
            task.id = bucket;
            task.output_ports.emplace_back();
            for (const auto &stage : plan.stages)
                read_bucket(task, stage, sources[stage.id].port, PartitionReadKind::Shuffle, bucket);
            result.tasks.push_back(std::move(task));
        }
    }
    result.id = static_cast<uint32_t>(plan.stages.size());
    plan.stages.push_back(std::move(result));
    if (group) append_group(plan, std::move(*group), shuffle_buckets);
    plan.result_stage = plan.stages.back().id;
    plan.partition_count = static_cast<uint32_t>(plan.stages.back().tasks.size());
    for (auto &stage : plan.stages)
        stage.shuffle_reads = analyze_physical_shuffle_reads(plan, stage).groups;
    validate_plan(plan);
    return plan;
}

} // namespace lemo
