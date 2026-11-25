// Spark 4.0.1 WriteBuilder.java default anonymous Write adapter; Apache-2.0.
#include "lemo/catalyst/connector/write/write_builder.hpp"
#include "lemo/catalyst/connector/write/supports_overwrite_v2.hpp"
#include "lemo/catalyst/catalog/supports_delete_v2.hpp"
#include "lemo/catalyst/connector/expressions/filter/always_true.hpp"
namespace lemo::catalyst::connector {
namespace {
class BuilderWrite final : public Write {
    struct GCArgs { cppgc::Member<const WriteBuilder> builder; };
    friend struct catalyst::NodeFactory<BuilderWrite>;
    static GCArgs prepare(PlanningOwnerAccess &access, WriteBuilder::Ptr builder) {
        if (!builder) throw std::invalid_argument("default Write requires its actual WriteBuilder");
        return {access.member(builder)};
    }
public:
    BuilderWrite(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Write(access), builder_(args.builder) {}
    PlanningBorrow<const BatchWrite> to_batch() const override {
        return CurrentAccess::get().local(builder_)->build_for_batch();
    }
    PlanningBorrow<const StreamingWrite> to_streaming() const override {
        return CurrentAccess::get().local(builder_)->build_for_streaming();
    }
    void Trace(cppgc::Visitor *visitor) const override { Write::Trace(visitor); visitor->Trace(builder_); }
private:
    cppgc::Member<const WriteBuilder> builder_;
};
}
Write::Ptr WriteBuilder::build() const {
    auto access = CurrentAccess::get();
    return catalyst::NodeFactory<BuilderWrite>::make(access, local_self<WriteBuilder>());
}
WriteBuilder::Ptr SupportsOverwriteV2::truncate() const {
    auto access = CurrentAccess::get();
    return overwrite({catalyst::NodeFactory<filter::AlwaysTrue>::make(access)});
}
} // namespace lemo::catalyst::connector
namespace lemo::catalyst {
bool SupportsDeleteV2::truncate_table() const {
    auto access = CurrentAccess::get();
    const Predicates predicates{NodeFactory<connector::filter::AlwaysTrue>::make(access)};
    const bool can_delete = can_delete_where(predicates);
    if (can_delete) delete_where(predicates);
    return can_delete;
}
} // namespace lemo::catalyst
