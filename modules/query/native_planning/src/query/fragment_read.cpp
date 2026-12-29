#include "lemo/native_planning/fragment_read.hpp"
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
#include <duckdb/parser/statement/select_statement.hpp>
#include <duckdb/planner/planner.hpp>
#include <stdexcept>

namespace lemo {
namespace {
namespace d = duckdb;
namespace p = physical;

void require(bool condition, const char *reason) {
    if (!condition) throw std::invalid_argument(std::string("fragment read: ") + reason);
}

void check_read(const NativeQuery &query) {
    validate_native_query(query);
    require(!query.native_analysis_only && query.relational && query.native_blocks.size() == 1,
        "expected one executable query block");
    const auto &block = query.native_blocks.front();
    require(block.kind == NativeQueryKind::Select && block.inputs.size() == 1 &&
        query.relational->relations.size() == 1 && block.inputs.front().source &&
        !block.inputs.front().sample && !block.project_set && block.windows.empty() &&
        !block.distinct && block.distinct_on.empty() && block.grouping_sets.empty() &&
        block.order.empty() && !block.has_slice && !block.with_ties && block.subqueries.empty(),
        "expected a fixed scan with projection, filter or ordinary aggregation");
}

NativeTaskFragment bind_template(d::Connection &connection, d::unique_ptr<d::QueryNode> node,
        std::vector<NativeTaskSource> sources, StorageSchema output) {
    NativeLogicalPlan plan;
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
    });
    validate_native_binding_environment(connection, plan.binding_environment);

    // The optimized tree already refers to these exact connection-local
    // proxies. Verify their projected ordinals without binding a second tree.
    std::vector<NativeFragmentSource> inputs;
    for (const auto &source : sources) inputs.push_back(native_source_definition(source));
    validate_native_fragment_inputs(connection, plan, inputs);
    return native_task_fragment(serialize_native_fragment(connection, plan),
        std::move(sources), std::move(output));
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

// A keyed consumer sees the same frozen source schema as the direct plan.
// Exchange only moves rows. The complete aggregation stays in DuckDB.
PlanStage hash_writer(d::Connection &connection, const NativeTaskSource &source,
        const NativePartitionContract &contract, uint32_t buckets, uint32_t stage_id,
        std::vector<PlanTask> tasks) {
    std::vector<uint32_t> keys;
    for (const auto &key : contract.keys)
        if (key.port == source.port) keys.push_back(key.field);
    require(!keys.empty(), "missing hash key for source");
    PlanStage stage;
    stage.id = stage_id;
    stage.native_fragment = bind_template(connection,
        connection.TableFunction(native_source_function(source.port))->GetQueryNode(), {source}, source.schema);
    require(stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
        "exchange producer is not row-local");
    stage.exchanges.emplace_back(stage_id + 1, 0, ExchangeKind::Hash, buckets, 0, keys);
    for (auto &task : tasks) task.output_ports.front() = {0, OutputLayout::Hash, buckets, 0, keys};
    stage.tasks = std::move(tasks);
    return stage;
}

std::vector<PlanTask> hash_readers(const std::vector<PlanStage> &producers, uint32_t buckets) {
    std::vector<PlanTask> tasks;
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task;
        task.id = bucket;
        task.output_ports.emplace_back();
        for (const auto &producer : producers) {
            const auto &exchange = producer.exchanges.front();
            const auto port = producer.native_fragment->sources.front().port;
            const auto slot = static_cast<uint32_t>(task.inputs.size());
            PlanInput input;
            input.producer = ProducerPartition{producer.id, producer.tasks.front().id, bucket, exchange.port};
            input.shuffle = SharedShuffleRead{0, static_cast<uint32_t>(producer.tasks.size()), bucket + 1};
            task.inputs.push_back(std::move(input));
            task.input_ports.push_back({port, {slot}, PartitionReadKind::Shuffle, exchange.id});
        }
        tasks.push_back(std::move(task));
    }
    return tasks;
}
} // namespace

ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
        NativePlanningRuntime &runtime, uint32_t shuffle_buckets) {
    check_read(query);
    require(shuffle_buckets && fits_plan_partition_limit(shuffle_buckets), "invalid shuffle bucket count");
    d::Connection connection(runtime.database());
    configure_native_query_dialect(connection, query);
    auto sources = native_query_detail::bind_sources(connection, query, fixed);
    const auto &table = fixed.at(sources.front().identity);
    ExecutionPlan plan;
    if (table.snapshot) plan.snapshots.push_back(*table.snapshot);

    PlanStage result;
    result.tasks = source_tasks(table, sources.front().port);
    result.native_fragment = bind_template(connection, native_query_detail::build_query(connection, query),
        std::move(sources), scalar_storage_schema(query.native_blocks.front().output_schema));
    const auto &contract = result.native_fragment->partitioning;
    if (result.tasks.size() > 1 && contract.scope != NativePartitionScope::RowLocal) {
        require(contract.scope == NativePartitionScope::HashAggregate,
            "multiple source tasks require a distribution proof");
        plan.stages.push_back(hash_writer(connection, result.native_fragment->sources.front(),
            contract, shuffle_buckets, 0, std::move(result.tasks)));
        result.tasks = hash_readers(plan.stages, shuffle_buckets);
    }
    result.id = plan.result_stage = static_cast<uint32_t>(plan.stages.size());
    plan.partition_count = static_cast<uint32_t>(result.tasks.size());
    plan.stages.push_back(std::move(result));
    validate_plan(plan);
    return plan;
}

} // namespace lemo
