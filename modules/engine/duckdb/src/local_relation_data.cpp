#include "lemo/duckdb/local_relation_data.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/common/types/column/column_data_collection.hpp>
#include <duckdb/common/types/column/column_data_scan_states.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <algorithm>
#include <stdexcept>
#include <utility>

namespace lemo {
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
    : impl_(std::make_shared<Impl>(require_owner(std::move(owner)), std::move(types), chunks, false)), count_(impl_->collection.Count()) {}
NativeLocalRelationData::NativeLocalRelationData(NativePlanningConnection owner,
    d::vector<d::LogicalType> types, const std::vector<std::reference_wrapper<d::DataChunk>> &chunks)
    : impl_(std::make_shared<Impl>(require_owner(owner.get()), std::move(types), chunks, true)), count_(impl_->collection.Count()) {}
NativeLocalRelationData::NativeLocalRelationData(std::shared_ptr<const Impl> impl, uint64_t offset, uint64_t count)
    : impl_(std::move(impl)), offset_(offset), count_(count) {}
bool NativeLocalRelationData::has_controlled_native_owner() const noexcept { return impl_->controlled_owner; }
bool NativeLocalRelationData::shares_backing(const NativeLocalRelationData &other) const noexcept { return impl_ == other.impl_; }
const d::vector<d::LogicalType> &NativeLocalRelationData::types() const { return impl_->collection.Types(); }
d::idx_t NativeLocalRelationData::row_count() const { return count_; }
std::shared_ptr<const NativeLocalRelationData> NativeLocalRelationData::slice(uint64_t offset, uint64_t count) const {
    if (offset > count_ || count > count_ - offset) throw std::out_of_range("native completed slice exceeds its fixed row domain");
    return std::shared_ptr<const NativeLocalRelationData>(new NativeLocalRelationData(impl_, offset_ + offset, count));
}
void NativeLocalRelationData::for_each_chunk(const std::function<void(const d::DataChunk &)> &visit, std::optional<d::idx_t> row_limit) const {
    if (!visit) throw std::invalid_argument("LocalRelation native scan requires a callback");
    const auto length = row_limit ? std::min<uint64_t>(*row_limit, count_) : count_;
    if (!length) return;
    const auto keep_alive = impl_;
    d::ColumnDataScanState state;
    d::DataChunk chunk;
    keep_alive->collection.InitializeScan(state);
    keep_alive->collection.InitializeScanChunk(chunk);
    uint64_t scanned = 0, visited = 0;
    while (visited < length && keep_alive->collection.Scan(state, chunk)) {
        const auto base = scanned; scanned += chunk.size();
        if (scanned <= offset_) continue;
        const auto start = offset_ > base ? offset_ - base : 0;
        const auto count = std::min<uint64_t>(chunk.size() - start, length - visited);
        d::DataChunk view; view.InitializeEmpty(types());
        view.Slice(chunk, start, start + count);
        visit(view); visited += count;
    }
    if (visited != length) throw std::logic_error("native immutable collection ended before its fixed slice");
}
class NativeLocalRelationData::Cursor final : public NativeBatchIterator {
    struct State {
        const std::shared_ptr<const Impl> owner;
        d::ColumnDataScanState scan;
        d::DataChunk chunk;
        uint64_t scanned = 0, emitted = 0;
        explicit State(std::shared_ptr<const Impl> source) : owner(std::move(source)) {
            owner->collection.InitializeScan(scan); owner->collection.InitializeScanChunk(chunk);
        }
    };
    struct OwnedBatch {
        const std::shared_ptr<const Impl> owner;
        d::DataChunk chunk;
        explicit OwnedBatch(std::shared_ptr<const Impl> value) : owner(std::move(value)) {}
    };
public:
    Cursor(std::shared_ptr<const Impl> owner, uint64_t offset, uint64_t count)
        : state_(std::make_unique<State>(std::move(owner))), offset_(offset), count_(count) {}
    bool has_next() override {
        if (pending_) return true;
        if (!state_) return false;
        try {
            auto &s = *state_;
            if (s.emitted == count_) { close(); return false; }
            while (s.owner->collection.Scan(s.scan, s.chunk)) {
                const auto base = s.scanned; s.scanned += s.chunk.size();
                if (s.scanned <= offset_) continue;
                const auto start = offset_ > base ? offset_ - base : 0;
                const auto count = std::min<uint64_t>(s.chunk.size() - start, count_ - s.emitted);
                d::DataChunk view; view.InitializeEmpty(s.owner->collection.Types());
                view.Slice(s.chunk, start, start + count);
                auto batch = std::make_shared<OwnedBatch>(s.owner);
                batch->chunk.Initialize(*s.owner->owner->context, s.owner->collection.Types(), count);
                // The next Scan can unpin scan-state buffers. Returned batches
                // therefore own a native vector copy, never a value loop/codec.
                view.Copy(batch->chunk);
                if (s.owner->collection.Types().empty()) batch->chunk.SetCardinality(count);
                auto *chunk = &batch->chunk;
                pending_ = std::shared_ptr<d::DataChunk>(std::move(batch), chunk);
                s.emitted += count;
                return true;
            }
            throw std::logic_error("native immutable iterator ended before its fixed slice");
        } catch (...) { close(); throw; }
    }
    std::shared_ptr<d::DataChunk> next() override {
        if (!has_next()) throw std::out_of_range("next on exhausted native batch iterator");
        return std::exchange(pending_, {});
    }
    void close() override { pending_.reset(); state_.reset(); }
private:
    std::unique_ptr<State> state_;
    std::shared_ptr<d::DataChunk> pending_;
    const uint64_t offset_, count_;
};
NativeBatchIteratorPtr NativeLocalRelationData::to_iterator() const {
    return std::make_shared<Cursor>(impl_, offset_, count_);
}
bool NativeLocalRelationData::equals(const NativeLocalRelationData &other) const {
    if (impl_ == other.impl_ && offset_ == other.offset_ && count_ == other.count_) return true;
    const auto left = impl_, right = other.impl_;
    if (row_count() != other.row_count() || types().size() != other.types().size()) return false;
    for (size_t i = 0; i < types().size(); ++i) {
        if (!types()[i].EqualsIncludingCollation(other.types()[i])) return false;
    }
    struct Scan {
        const std::shared_ptr<const Impl> owner;
        const uint64_t offset, count;
        d::ColumnDataScanState state;
        d::DataChunk batch, view;
        uint64_t scanned = 0, emitted = 0;
        Scan(std::shared_ptr<const Impl> source, uint64_t start, uint64_t length)
            : owner(std::move(source)), offset(start), count(length) {
            owner->collection.InitializeScan(state); owner->collection.InitializeScanChunk(batch);
            view.InitializeEmpty(owner->collection.Types());
        }
        bool next() {
            if (emitted == count) return false;
            while (owner->collection.Scan(state, batch)) {
                const auto base = scanned; scanned += batch.size();
                if (scanned <= offset) continue;
                const auto start = offset > base ? offset - base : 0;
                const auto length = std::min<uint64_t>(batch.size() - start, count - emitted);
                view.Slice(batch, start, start + length); emitted += length; return true;
            }
            throw std::logic_error("native equality scan ended before its fixed slice");
        }
    };
    Scan ls(left, offset_, count_), rs(right, other.offset_, other.count_);
    d::DataChunk lview, rview;
    lview.InitializeEmpty(types()); rview.InitializeEmpty(types());
    d::idx_t li = 0, ri = 0;
    bool have_left = ls.next(), have_right = rs.next();
    while (have_left && have_right) {
        const auto count = std::min(ls.view.size() - li, rs.view.size() - ri);
        lview.Slice(ls.view, li, li + count); rview.Slice(rs.view, ri, ri + count);
        for (size_t col = 0; col < types().size(); ++col) {
            // Exact native comparison, NULLs equal; no Value extraction,
            // approximate result equality, SQL text, or cspark value kernel.
            if (d::VectorOperations::NotDistinctFrom(lview.data[col], rview.data[col],
                    nullptr, count, nullptr, nullptr) != count) return false;
        }
        li += count; ri += count;
        if (li == ls.view.size()) { have_left = ls.next(); li = 0; }
        if (ri == rs.view.size()) { have_right = rs.next(); ri = 0; }
    }
    return !have_left && !have_right;
}
} // namespace lemo
