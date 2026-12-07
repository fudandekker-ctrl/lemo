// Spark 4.0.1 MonotonicallyIncreasingID.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once

#include "lemo/catalyst/expressions/nondeterministic.hpp"

namespace lemo::catalyst {

// Internal target-row identity for MERGE. The Task owns the partition and
// numbering context. This expression has no standalone scalar evaluator.
class MonotonicallyIncreasingID final : public NondeterministicExpression<LeafExpression> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct NodeFactory<MonotonicallyIncreasingID>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        return {capture_origin(), prepare_children(access, {})};
    }
public:
    MonotonicallyIncreasingID(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NondeterministicExpression(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable() const override { return false; }
    bool stateful() const override { return true; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BIGINT; }
    std::string node_name() const override { return "monotonically_increasing_id"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("monotonically_increasing_id has no children");
        auto access = CurrentAccess::get();
        return NodeFactory<MonotonicallyIncreasingID>::make(access);
    }
};

} // namespace lemo::catalyst
