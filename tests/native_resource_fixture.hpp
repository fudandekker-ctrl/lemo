#pragma once
#include "native_query_fixture.hpp"
#include "cspark/native_planning/physical.hpp"
#include "cspark/native_planning/task.hpp"
#include <stdexcept>

namespace cspark::test {
// Fixed source-free workloads for resource/cancellation contracts. These are
// query values only; binding and optimization remain production APIs.
inline NativeQuery resource_query_fixture(int64_t rows = 0, bool grouped = false) {
    if (rows < 0 || (grouped && !rows)) throw std::invalid_argument("invalid resource fixture workload");
    NativeQuery query;query.native_query_version = rows ? 22 : 19;
    query.native_root = 1;query.relational = LogicalPlan{};query.native_blocks = {NativeQueryBlock{}};
    if (!rows) {
        query_outputs(query,{{"value",integer_expression(42)}});
        return query;
    }
    NativeQueryInput series;series.kind = NativeQueryInputKind::IntegerSeries;
    series.alias = "work";series.schema = {{1,"value",{},false}};
    series.generator = NativeQueryGenerator{{},integer_expression(0),integer_expression(rows-1),integer_expression(1),false};
    auto &block = query.native_blocks.front();block.inputs = {series};
    block.joins = {{1,0,0,NativeJoinKind::Inner,{}}};block.join_root = 1;block.aggregation = true;
    const auto value = bind_column(1,"work",series.schema,"value");
    if (grouped) {
        block.groups = {value};query_outputs(query,{{"value",value}});
        block.output_schema.front().nullable = true;
    } else {
        const DataType sum_type{TypeKind::Decimal,38,0};
        block.aggregates = {{"sum",sum_type,{scalar_expression("mod",{value,integer_expression(997)})}}};
        block.having = comparison_expression(">=",aggregate_reference(sum_type,1),cast_expression(integer_expression(0),sum_type));
        query_outputs(query,{{"value",integer_expression(42)}});
    }
    return query;
}
// Source-free Worker workloads must stay inside one Task: splitting generator
// and aggregation would move the memory/cancellation fault to another Attempt.
// Copy the production-bound native tree unchanged and use the production codec;
// no fixture lowering, LocalPlan conversion or distribution selection occurs here.
inline NativeTaskFragment resource_fragment_fixture(int64_t rows = 0, bool grouped = false) {
    const auto query = resource_query_fixture(rows,grouped);
    auto build = build_native_physical_query(query,{});
    auto logical = build.session->copy_logical_plan();
    if (!native_fragment_sources(*logical.root).empty())
        throw std::invalid_argument("resource fixture must be source-free");
    duckdb::DuckDB database(nullptr);
    duckdb::Connection connection(database);
    return native_task_fragment(serialize_native_fragment(connection,logical),{},query.native_blocks.front().output_schema);
}
} // namespace cspark::test
