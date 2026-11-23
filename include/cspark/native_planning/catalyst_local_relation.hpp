#pragma once
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/duckdb/local_relation_data.hpp"
namespace cspark {
// Upper adapter: no Catalyst dependency is added to the native service library.
std::shared_ptr<const catalyst::LocalRelationData> catalyst_local_relation_data(
    std::shared_ptr<const NativeLocalRelationData>);
// Rejects data supplied by an unknown backend rather than decoding rows.
std::shared_ptr<const NativeLocalRelationData> native_local_relation_data(const catalyst::LocalRelationData &);
class NativeLocalRelationEvaluator final : public catalyst::LocalRelationEvaluator {
public:
    explicit NativeLocalRelationEvaluator(std::shared_ptr<duckdb::Connection> owner) : owner_(std::move(owner)) {
        if (!owner_ || !owner_->context) throw std::invalid_argument("missing LocalRelation native connection");
    }
    std::shared_ptr<const catalyst::LocalRelationData> project(const catalyst::Project &, const catalyst::LocalRelation &) const override;
    std::shared_ptr<const catalyst::LocalRelationData> filter(const catalyst::Filter &, const catalyst::LocalRelation &) const override;
    std::shared_ptr<const catalyst::LocalRelationData> limit(const catalyst::LocalRelation &, int32_t) const override;
private:
    const std::shared_ptr<duckdb::Connection> owner_;
};
} // namespace cspark
