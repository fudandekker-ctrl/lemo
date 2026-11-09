#pragma once
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>

namespace cspark::native_physical {
// Match pinned DuckDB Binder::Bind(LogicalPlanStatement)'s table-index walk.
// Boundary children are replaced before this private skeleton is resolved or run.
inline duckdb::TableIndex region_max_table_index(const duckdb::LogicalOperator &op) {
    duckdb::TableIndex result(0);
    for (const auto &index : op.GetTableIndex())
        if (index.index > result.index) result = index;
    for (const auto &child : op.children) {
        const auto index = region_max_table_index(*child);
        if (index.index > result.index) result = index;
    }
    return result;
}

inline duckdb::unique_ptr<duckdb::LogicalOperator> copy_region_node(
        duckdb::LogicalOperator &op, duckdb::ClientContext &context) {
    duckdb::vector<duckdb::unique_ptr<duckdb::LogicalOperator>> boundaries;
    boundaries.reserve(op.children.size());
    for (const auto &child : op.children)
        boundaries.push_back(duckdb::make_uniq<duckdb::LogicalDummyScan>(region_max_table_index(*child)));

    duckdb::unique_ptr<duckdb::LogicalOperator> copied;
    {
        // Allocate before detaching. Restore the original tree even if serialization
        // or deserialization throws; no boundary subtree is copied or destroyed.
        struct RestoreChildren {
            duckdb::LogicalOperator &op;
            duckdb::vector<duckdb::unique_ptr<duckdb::LogicalOperator>> children;
            explicit RestoreChildren(duckdb::LogicalOperator &value) : op(value) {
                children.swap(op.children);
            }
            ~RestoreChildren() { children.swap(op.children); }
        } restore(op);
        copied = op.Copy(context);
    }
    copied->children = std::move(boundaries);
    return copied;
}
}
