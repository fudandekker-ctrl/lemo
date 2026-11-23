#include "cspark/spark_task/local_table_scan.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <algorithm>

namespace cspark {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_local_table_scan(duckdb::Connection &connection,
    const execution::LocalTableScanExec &scan, uint64_t offset, uint64_t count, duckdb::TableIndex index) {
    namespace d = duckdb;
    if (!connection.context) throw std::invalid_argument("LocalTableScan requires a native target connection");
    if (scan.get_stream()) throw std::invalid_argument("LocalTableScan streaming input is not supported by the batch Task backend");
    const auto total = scan.rows() ? scan.rows()->row_count() : uint64_t(0);
    if (offset > total || count > total - offset)
        throw std::invalid_argument("LocalTableScan slice is outside the owned collection");
    // LocalTableScanExec qualifies output/rows through the existing LocalRelation
    // schema boundary. An unknown backend is rejected even for an empty slice.
    const auto data = scan.rows() ? native_local_relation_data(*scan.rows()) : nullptr;
    d::vector<d::LogicalType> types;
    for (const auto &attribute : scan.output()) types.push_back(attribute->data_type());
    // DuckDB 2.0.0 LogicalColumnDataGet constructors require !types.empty().
    // Preserve zero-column row multiplicity by refusing this unsupported scan,
    // rather than introducing a synthetic column or silently dropping rows.
    if (types.empty()) throw std::invalid_argument("LocalTableScan zero-column native scan is not supported");
    auto collection = d::make_uniq<d::ColumnDataCollection>(*connection.context, types);
    if (data && count != 0) {
        uint64_t consumed = 0, remaining = count;
        data->for_each_chunk([&](const d::DataChunk &source) {
            const auto skip = std::min<uint64_t>(offset > consumed ? offset - consumed : 0, source.size());
            const auto take = std::min<uint64_t>(remaining, source.size() - skip);
            consumed += source.size();
            if (take == 0) return;
            d::DataChunk view;
            view.InitializeEmpty(types);
            view.Slice(source, static_cast<d::idx_t>(skip), static_cast<d::idx_t>(skip + take));
            // This is the owned LocalRelation input boundary, not downstream
            // operator materialization. Copy only this Task's selected native
            // batches into allocations belonging to the target connection.
            d::DataChunk owned;
            owned.Initialize(*connection.context, types);
            view.Copy(owned);
            owned.SetChildCardinality(static_cast<d::idx_t>(take));
            collection->Append(owned);
            remaining -= take;
        }, static_cast<d::idx_t>(offset + count));
        if (remaining != 0) throw std::logic_error("LocalTableScan native collection cardinality differs from its descriptor");
    }
    auto result = d::make_uniq<d::LogicalColumnDataGet>(index, types, std::move(collection));
    result->estimated_cardinality = static_cast<d::idx_t>(count);
    return result;
}
} // namespace cspark
