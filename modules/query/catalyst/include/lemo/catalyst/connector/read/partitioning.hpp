// Spark 4.0.1 connector/read/partitioning/{Partitioning,KeyGroupedPartitioning,UnknownPartitioning}.java.
// Apache-2.0; 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/connector/expressions/expression.hpp"

namespace lemo::catalyst::connector {

class Partitioning : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const Partitioning>;
    virtual int32_t num_partitions() const = 0;
protected:
    explicit Partitioning(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

class UnknownPartitioning final : public Partitioning {
    struct GCArgs {
        int32_t count;
    };
    friend struct catalyst::NodeFactory<UnknownPartitioning>;
    static GCArgs prepare(PlanningOwnerAccess &, int32_t count) { return {count}; }
public:
    UnknownPartitioning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Partitioning(access), count_(args.count) {}
    int32_t num_partitions() const override { return count_; }
private:
    int32_t count_;
};

class KeyGroupedPartitioning final : public Partitioning {
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        Stored keys;
        int32_t count;
    };
    friend struct catalyst::NodeFactory<KeyGroupedPartitioning>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Children keys, int32_t count) {
        Stored stored;
        for (auto key : keys) {
            if (!key) throw std::invalid_argument("null connector partition key");
            stored.push_back(access.member(key));
        }
        return {std::move(stored), count};
    }
public:
    KeyGroupedPartitioning(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Partitioning(access), keys_(std::move(args.keys)), count_(args.count) {}
    Expression::Children keys() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<Stored>::read(access, keys_);
    }
    int32_t num_partitions() const override { return count_; }
    void Trace(cppgc::Visitor *visitor) const override {
        Partitioning::Trace(visitor);
        for (auto key : keys_) visitor->Trace(key);
    }
private:
    Stored keys_;
    int32_t count_;
};

} // namespace lemo::catalyst::connector
