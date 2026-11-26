#pragma once
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace lemo {
struct NativeJoinIndexes { duckdb::TableIndex mark, projection, payload, row_identity; };
// Complete native local join tree. Distribution is prepared outside this Task;
// the native engine owns predicate evaluation, algorithm selection and storage.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_shuffled_join(
    duckdb::Connection &, const execution::joins::ShuffledJoin &,
    duckdb::unique_ptr<duckdb::LogicalOperator> left,
    duckdb::unique_ptr<duckdb::LogicalOperator> right,
    std::optional<NativeJoinIndexes> indexes = {});
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_cartesian_product(
    duckdb::Connection &, const execution::joins::CartesianProductExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator> left,
    duckdb::unique_ptr<duckdb::LogicalOperator> right);
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_broadcast_nested_loop_join(
    duckdb::Connection &, const execution::joins::BroadcastNestedLoopJoinExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator> left,
    duckdb::unique_ptr<duckdb::LogicalOperator> right,
    std::optional<NativeJoinIndexes> indexes = {});
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_broadcast_hash_join(
    duckdb::Connection &, const execution::joins::BroadcastHashJoinExec &,
    duckdb::unique_ptr<duckdb::LogicalOperator> left,
    duckdb::unique_ptr<duckdb::LogicalOperator> right,
    std::optional<NativeJoinIndexes> indexes = {});
} // namespace lemo
