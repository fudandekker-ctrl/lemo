#include "lemo/spark_task/local_table_scan.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/operator/logical_column_data_get.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <algorithm>

namespace lemo {
duckdb::unique_ptr<duckdb::LogicalOperator> compile_native_local_table_scan(duckdb::Connection &connection,
    const execution::LocalTableScanExec &scan, uint64_t offset, uint64_t count, duckdb::TableIndex index,
    std::optional<duckdb::TableIndex> zero_column_projection) {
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
    // LogicalColumnDataGet requires a physical column. A zero-field row bag
    // uses the existing private BIGINT witness, never a Catalyst attribute.
    const bool zero_columns=types.empty();
    if (zero_columns) {
        if (!zero_column_projection || *zero_column_projection==index)
            throw std::invalid_argument("zero-column LocalTableScan requires its owning projection index");
        types.push_back(d::LogicalType::BIGINT);
    }
    auto collection = d::make_uniq<d::ColumnDataCollection>(*connection.context, types);
    if (zero_columns) {
        // The immutable snapshot already authenticates cardinality and slice
        // bounds. Append native constant batches; no business value is decoded
        // or fabricated, and each original zero-field row retains one slot.
        uint64_t remaining=count;
        while (remaining) {
            const auto take=static_cast<d::idx_t>(std::min<uint64_t>(remaining,STANDARD_VECTOR_SIZE));
            d::DataChunk witness;witness.Initialize(*connection.context,types);
            witness.data[0].Reference(d::Value::BIGINT(1), d::count_t(take));
            witness.SetCardinality(take);
            collection->Append(witness);
            remaining-=take;
        }
    } else if (data && count != 0) {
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
    if (!zero_columns) return result;
    // Keep the semantic zero-column boundary until row-domain retention lifts
    // it to the canonical private carrier in the actual Task output layout.
    auto projected=d::make_uniq<d::LogicalProjection>(*zero_column_projection,
        d::vector<d::unique_ptr<d::Expression>>{});
    projected->children.push_back(std::move(result));
    projected->ResolveOperatorTypes();
    return projected;
}
} // namespace lemo
