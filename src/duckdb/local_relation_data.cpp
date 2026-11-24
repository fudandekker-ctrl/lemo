#include "cspark/duckdb/local_relation_data.hpp"
#include "cspark/duckdb/planning_connection.hpp"
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/column/column_data_scan_states.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace d = duckdb;
struct NativeLocalRelationData::Impl {
    // Declaration order keeps the client/database and buffer manager alive
    // through destruction of every native collection allocation.
    const std::shared_ptr<d::Connection> owner;
    const bool controlled_owner;
    d::ColumnDataCollection collection;
    Impl(std::shared_ptr<d::Connection> connection, d::vector<d::LogicalType> types,
         const std::vector<std::reference_wrapper<d::DataChunk>> &chunks, bool controlled)
        : owner(std::move(connection)), controlled_owner(controlled), collection(*owner->context, std::move(types)) {
        for (const auto &item : chunks) {
            const auto &input_types = item.get().GetTypes();
            if (input_types.size() != collection.Types().size())
                throw std::invalid_argument("LocalRelation native column count mismatch");
            for (size_t i = 0; i < input_types.size(); ++i) {
                if (!input_types[i].EqualsIncludingCollation(collection.Types()[i]))
                    throw std::invalid_argument("LocalRelation native column type mismatch");
            }
            // Empty batches contribute no rows, but were still type-checked.
            // Avoid creating a zero-count native segment in an empty snapshot.
            if (item.get().size() == 0) continue;
            // Append may flatten complex vectors. Give it a separate reference
            // object so callers retain their input vector layout and ownership.
            d::DataChunk reference;
            reference.InitializeEmpty(collection.Types());
            reference.Reference(item.get());
            collection.Append(reference);
        }
    }
};
namespace {
std::shared_ptr<d::Connection> require_owner(std::shared_ptr<d::Connection> owner) {
    if (!owner || !owner->context) throw std::invalid_argument("LocalRelation native data requires a live owner");
    return owner;
}
}
NativeLocalRelationData::NativeLocalRelationData(std::shared_ptr<d::Connection> owner,
    d::vector<d::LogicalType> types, const std::vector<std::reference_wrapper<d::DataChunk>> &chunks)
    : impl_(std::make_shared<Impl>(require_owner(std::move(owner)), std::move(types), chunks, false)) {}
NativeLocalRelationData::NativeLocalRelationData(NativePlanningConnection owner,
    d::vector<d::LogicalType> types, const std::vector<std::reference_wrapper<d::DataChunk>> &chunks)
    : impl_(std::make_shared<Impl>(require_owner(owner.get()), std::move(types), chunks, true)) {}
bool NativeLocalRelationData::has_controlled_native_owner() const noexcept { return impl_->controlled_owner; }
bool NativeLocalRelationData::shares_backing(const NativeLocalRelationData &other) const noexcept { return impl_ == other.impl_; }
const d::vector<d::LogicalType> &NativeLocalRelationData::types() const { return impl_->collection.Types(); }
d::idx_t NativeLocalRelationData::row_count() const { return impl_->collection.Count(); }
void NativeLocalRelationData::for_each_chunk(const std::function<void(const d::DataChunk &)> &visit, std::optional<d::idx_t> row_limit) const {
    if (!visit) throw std::invalid_argument("LocalRelation native scan requires a callback");
    if (row_limit && *row_limit == 0) return;
    const auto keep_alive = impl_;
    d::ColumnDataScanState state;
    d::DataChunk chunk;
    keep_alive->collection.InitializeScan(state);
    keep_alive->collection.InitializeScanChunk(chunk);
    d::idx_t visited = 0;
    while ((!row_limit || visited < *row_limit) && keep_alive->collection.Scan(state, chunk)) {
        visit(chunk);
        visited += chunk.size();
    }
}
bool NativeLocalRelationData::equals(const NativeLocalRelationData &other) const {
    if (impl_ == other.impl_) return true;
    const auto left = impl_, right = other.impl_;
    if (row_count() != other.row_count() || types().size() != other.types().size()) return false;
    for (size_t i = 0; i < types().size(); ++i) {
        if (!types()[i].EqualsIncludingCollation(other.types()[i])) return false;
    }
    d::ColumnDataScanState ls, rs;
    d::DataChunk lc, rc, lview, rview;
    left->collection.InitializeScan(ls); right->collection.InitializeScan(rs);
    left->collection.InitializeScanChunk(lc); right->collection.InitializeScanChunk(rc);
    lview.InitializeEmpty(types()); rview.InitializeEmpty(types());
    d::idx_t li = 0, ri = 0;
    bool have_left = left->collection.Scan(ls, lc), have_right = right->collection.Scan(rs, rc);
    while (have_left && have_right) {
        const auto count = std::min(lc.size() - li, rc.size() - ri);
        lview.Slice(lc, li, li + count); rview.Slice(rc, ri, ri + count);
        for (size_t col = 0; col < types().size(); ++col) {
            // Exact native comparison, NULLs equal; no Value extraction,
            // approximate result equality, SQL text, or cspark value kernel.
            if (d::VectorOperations::NotDistinctFrom(lview.data[col], rview.data[col],
                    nullptr, count, nullptr, nullptr) != count) return false;
        }
        li += count; ri += count;
        if (li == lc.size()) { have_left = left->collection.Scan(ls, lc); li = 0; }
        if (ri == rc.size()) { have_right = right->collection.Scan(rs, rc); ri = 0; }
    }
    return !have_left && !have_right;
}
} // namespace cspark
