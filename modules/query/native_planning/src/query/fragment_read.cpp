#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/plan/source_inputs.hpp"
#include "../shared/fixed_source.hpp"
#include "query_internal.hpp"

#include <duckdb/main/client_context.hpp>
#include <duckdb/main/connection.hpp>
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
} // namespace

ExecutionPlan compile_fragment_read(const NativeQuery &query, const TableCatalog &fixed,
        NativePlanningRuntime &runtime) {
    check_read(query);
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
    require(result.tasks.size() == 1 ||
        result.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
        "multiple source tasks require a distribution proof");
    plan.partition_count = static_cast<uint32_t>(result.tasks.size());
    plan.stages.push_back(std::move(result));
    validate_plan(plan);
    return plan;
}

} // namespace lemo
