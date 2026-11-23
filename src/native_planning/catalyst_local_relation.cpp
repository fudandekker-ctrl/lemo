#include "cspark/native_planning/catalyst_local_relation.hpp"
namespace cspark {
namespace {
class NativeData final : public catalyst::LocalRelationData {
public:
    explicit NativeData(std::shared_ptr<const NativeLocalRelationData> data) : data_(std::move(data)) {
        if (!data_) throw std::invalid_argument("null native LocalRelation data adapter");
    }
    const auto &native_data() const { return data_; }
    uint64_t row_count() const override { return data_->row_count(); }
    const duckdb::vector<duckdb::LogicalType> &types() const override { return data_->types(); }
    bool equals(const catalyst::LocalRelationData &other) const override {
        const auto *native = dynamic_cast<const NativeData *>(&other);
        return native && data_->equals(*native->data_);
    }
private:
    const std::shared_ptr<const NativeLocalRelationData> data_;
};
}
std::shared_ptr<const catalyst::LocalRelationData> catalyst_local_relation_data(
    std::shared_ptr<const NativeLocalRelationData> data) {
    return std::make_shared<NativeData>(std::move(data));
}
std::shared_ptr<const NativeLocalRelationData> native_local_relation_data(const catalyst::LocalRelationData &data) {
    const auto *native = dynamic_cast<const NativeData *>(&data);
    if (!native) throw std::invalid_argument("unported LocalRelation data provider");
    return native->native_data();
}
} // namespace cspark
