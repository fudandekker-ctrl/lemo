#include "lemo/execution/collected_plan_result.hpp"
#include <algorithm>
namespace lemo::execution::collected_detail {
class EmptyResultTypes final {
public:
    explicit EmptyResultTypes(const std::vector<catalyst::AttributePtr> &output) {
        for (auto attribute : output) {
            if (!attribute) throw std::invalid_argument("empty result has a null output attribute");
            types_.push_back(catalyst::NativeQualification<duckdb::LogicalType>::prepare(attribute->data_type()));
        }
    }
    const duckdb::vector<duckdb::LogicalType> &get() const { return types_; }
private:
    duckdb::vector<duckdb::LogicalType> types_;
};
} // namespace lemo::execution::collected_detail
namespace lemo::catalyst {
template<> struct NativeQualification<execution::collected_detail::EmptyResultTypes> {
    using Value = execution::collected_detail::EmptyResultTypes;
    static Value prepare(Value value) { validate(value); return value; }
    static void validate(const Value &value) {
        for (const auto &type : value.get()) NativeQualification<duckdb::LogicalType>::validate(type);
    }
};
} // namespace lemo::catalyst
namespace lemo::execution::collected_detail {
class EmptyCursor final : public NativeBatchIterator {
public:
    bool has_next() override { return false; }
    std::shared_ptr<duckdb::DataChunk> next() override { throw std::out_of_range("empty result cursor is exhausted"); }
    void close() override {}
};
class EmptyResultData final : public catalyst::LocalRelationData {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<EmptyResultTypes>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<EmptyResultData>;
    static GCArgs prepare(PlanningOwnerAccess &, const std::vector<catalyst::AttributePtr> &output) {
        return {Fields(std::make_tuple(catalyst::qualify_native(EmptyResultTypes(output))))};
    }
public:
    EmptyResultData(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LocalRelationData(access), fields_(std::move(args.fields)) {}
    uint64_t row_count() const override { return 0; }
    const duckdb::vector<duckdb::LogicalType> &types() const override { return fields_.get<0>().get().get(); }
    bool equals(const catalyst::LocalRelationData &other) const override {
        if (!dynamic_cast<const EmptyResultData *>(&other) || other.types().size() != types().size()) return false;
        for (size_t i = 0; i < types().size(); ++i)
            if (!types()[i].EqualsIncludingCollation(other.types()[i])) return false;
        return true;
    }
    PlanningBorrow<const catalyst::LocalRelationData> slice(uint64_t offset, uint64_t count) const override {
        if (offset || count) throw std::out_of_range("empty result slice exceeds its zero-row domain");
        return local_self<EmptyResultData>();
    }
    NativeBatchIteratorPtr to_iterator() const override { return std::make_shared<EmptyCursor>(); }
    void Trace(cppgc::Visitor *visitor) const override { LocalRelationData::Trace(visitor); fields_.Trace(visitor); }
private:
    const Fields fields_;
};
} // namespace lemo::execution::collected_detail
namespace lemo::execution {
CollectedPlanResult::Ptr CollectedPlanResult::empty(const std::vector<catalyst::AttributePtr> &output) {
    auto access = catalyst::CurrentAccess::get();
    auto data = catalyst::NodeFactory<collected_detail::EmptyResultData>::make(access, output);
    return catalyst::NodeFactory<CollectedPlanResult>::make(access, data);
}
CollectedPlanResult::Ptr CollectedPlanResult::slice(uint64_t offset, uint64_t count) const {
    if (offset > row_count() || count > row_count() - offset)
        throw std::out_of_range("completed result slice exceeds its immutable row domain");
    if (offset == 0 && count == row_count()) return local_self<CollectedPlanResult>();
    auto access = catalyst::CurrentAccess::get();
    const auto sliced = data()->slice(offset, count);
    if (!sliced || sliced->row_count() != count || sliced->types().size() != types().size())
        throw std::logic_error("completed result slice provider changed its row or column domain");
    for (size_t i = 0; i < types().size(); ++i)
        if (!types()[i].EqualsIncludingCollation(sliced->types()[i]))
            throw std::logic_error("completed result slice provider changed its native types");
    return catalyst::NodeFactory<CollectedPlanResult>::make(access, sliced);
}
CollectedPlanResult::Ptr CollectedPlanResult::take(int32_t count) const {
    return slice(0, count <= 0 ? 0 : std::min(uint64_t(count), row_count()));
}
CollectedPlanResult::Ptr CollectedPlanResult::tail(int32_t count) const {
    const auto size = count <= 0 ? 0 : std::min(uint64_t(count), row_count());
    return slice(row_count() - size, size);
}
} // namespace lemo::execution
