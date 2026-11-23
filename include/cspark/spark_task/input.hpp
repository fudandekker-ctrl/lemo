#pragma once
#include "cspark/execution/spark_plan.hpp"
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/logical_operator.hpp>
namespace duckdb { class Connection; }
namespace cspark {
struct NativeTaskSource;
// Empty ordinals is an explicit zero-column projection, distinct from identity.
class NativeInputProjection final {
public:
    static NativeInputProjection identity() { return NativeInputProjection(true,{}); }
    static NativeInputProjection columns(std::vector<uint32_t> columns) { return NativeInputProjection(false,std::move(columns)); }
    bool is_identity() const { return identity_; }
    const std::vector<uint32_t> &ordinals() const { return columns_; }
private:
    NativeInputProjection(bool identity,std::vector<uint32_t> columns) : identity_(identity),columns_(std::move(columns)) {}
    bool identity_;
    std::vector<uint32_t> columns_;
};
// Metadata-only Task input binding shared by genuine Scan and Shuffle boundaries.
// Caller verifies the boundary role. No row loop, file discovery or IO occurs.
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_boundary_input(
    duckdb::Connection &, const execution::SparkPlan::Attributes &, const NativeTaskSource &,
    duckdb::Binder &task_index_owner, const std::vector<uint32_t> &output_to_source_column = {});
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_boundary_input(
    duckdb::Connection &, const execution::SparkPlan::Attributes &, const NativeTaskSource &,
    duckdb::Binder &task_index_owner, const NativeInputProjection &);
}
