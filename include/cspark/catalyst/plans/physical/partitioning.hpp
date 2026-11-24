/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
#include <set>

namespace cspark::catalyst {
class Partitioning;
class ShuffleSpec;
class ClusteredDistribution;
using PartitioningPtr=execution::PlanningBorrow<const Partitioning>;
using ShuffleSpecPtr=execution::PlanningBorrow<const ShuffleSpec>;
struct ShuffleSpecOptions { bool require_all_cluster_keys_for_co_partition=true; };
class Distribution : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~Distribution()=default;
    virtual std::optional<int32_t> required_num_partitions() const=0;
    virtual PartitioningPtr create_partitioning(int32_t) const=0;
};
class UnspecifiedDistribution final : public execution::PlanningHeapObject, public Distribution {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnspecifiedDistribution>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    UnspecifiedDistribution(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Distribution::Trace(visitor); }
    std::optional<int32_t> required_num_partitions() const override { return {}; }
    PartitioningPtr create_partitioning(int32_t) const override;
};
class AllTuples final : public execution::PlanningHeapObject, public Distribution {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<AllTuples>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    AllTuples(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Distribution::Trace(visitor); }
    std::optional<int32_t> required_num_partitions() const override { return 1; }
    PartitioningPtr create_partitioning(int32_t) const override;
};
class ClusteredDistribution final : public execution::PlanningHeapObject, public Distribution {
    using StoredExpressions = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { std::tuple<StoredExpressions, bool, std::optional<int32_t>> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ClusteredDistribution>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Expression::Children, bool = false, std::optional<int32_t> = {});
public:
    ClusteredDistribution(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Children clustering() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredExpressions>::read(access, fields_.get<0>());
    }
    execution::PlanningBorrow<const ClusteredDistribution> self() const {
        return local_self<ClusteredDistribution>();
    }
    bool require_all_cluster_keys() const { return fields_.get<1>(); }
    bool are_all_cluster_keys_matched(const Expression::Children &) const;
    std::optional<int32_t> required_num_partitions() const override { return fields_.get<2>(); }
    PartitioningPtr create_partitioning(int32_t) const override;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Distribution::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<StoredExpressions, bool, std::optional<int32_t>> fields_;
};
class OrderedDistribution final : public execution::PlanningHeapObject, public Distribution {
    using StoredOrdering = std::vector<cppgc::Member<const SortOrder>>;
    struct GCArgs { std::tuple<StoredOrdering> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<OrderedDistribution>;
    static Prepared prepare(execution::PlanningOwnerAccess &, SortOrder::Ordering);
public:
    OrderedDistribution(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    SortOrder::Ordering ordering() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredOrdering>::read(access, fields_.get<0>());
    }
    bool are_all_cluster_keys_matched(const Expression::Children &) const;
    std::optional<int32_t> required_num_partitions() const override { return {}; }
    PartitioningPtr create_partitioning(int32_t) const override;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Distribution::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<StoredOrdering> fields_;
};
// Planning mode identity only. The source InternalRow transforms are owned by
// the complete native Task/backend adapter, not implemented in this library.
class BroadcastMode : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    using Ptr=execution::PlanningBorrow<const BroadcastMode>;
    virtual ~BroadcastMode()=default;
    virtual Ptr canonicalized() const=0;
    bool operator==(const BroadcastMode &other) const;
protected:
    virtual bool same_parameters(const BroadcastMode &) const=0;
};
class IdentityBroadcastMode final : public execution::PlanningHeapObject, public BroadcastMode {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<IdentityBroadcastMode>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    IdentityBroadcastMode(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); BroadcastMode::Trace(visitor); }
    static Ptr instance();
    Ptr canonicalized() const override { return instance(); }
protected:
    bool same_parameters(const BroadcastMode &) const override { return true; }
};
class BroadcastDistribution final : public execution::PlanningHeapObject, public Distribution {
    struct GCArgs { std::tuple<cppgc::Member<const BroadcastMode>> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<BroadcastDistribution>;
    static Prepared prepare(execution::PlanningOwnerAccess &, BroadcastMode::Ptr);
public:
    BroadcastDistribution(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    BroadcastMode::Ptr mode() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Distribution::Trace(visitor); fields_.Trace(visitor); }
    std::optional<int32_t> required_num_partitions() const override { return 1; }
    PartitioningPtr create_partitioning(int32_t) const override;
private:
    PlanningFields<cppgc::Member<const BroadcastMode>> fields_;
};
class Partitioning : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~Partitioning()=default;
    virtual int32_t num_partitions() const=0;
    virtual bool satisfies(const Distribution &) const final;
    virtual ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const;
    bool operator==(const Partitioning &) const;
protected:
    virtual bool satisfies0(const Distribution &) const;
    virtual bool same_partitioning_parameters(const Partitioning &) const=0;
};
class UnknownPartitioning final : public execution::PlanningHeapObject, public Partitioning {
    struct GCArgs { std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnknownPartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &, int32_t count) { return {{{count}}}; }
public:
    UnknownPartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const override { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Partitioning::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_partitioning_parameters(const Partitioning &other) const override { return num_partitions() == other.num_partitions(); }
private:
    PlanningFields<int32_t> fields_;
};
class RoundRobinPartitioning final : public execution::PlanningHeapObject, public Partitioning {
    struct GCArgs { std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<RoundRobinPartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &, int32_t count) { return {{{count}}}; }
public:
    RoundRobinPartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const override { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Partitioning::Trace(visitor); fields_.Trace(visitor); }
protected:
    bool same_partitioning_parameters(const Partitioning &other) const override { return num_partitions() == other.num_partitions(); }
private:
    PlanningFields<int32_t> fields_;
};
class SinglePartition final : public execution::PlanningHeapObject, public Partitioning {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<SinglePartition>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    SinglePartition(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Partitioning::Trace(visitor); }
    static PartitioningPtr instance();
    int32_t num_partitions() const override { return 1; }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &, ShuffleSpecOptions = {}) const override;
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override { return true; }
};
class HashPartitioningLike : public Unevaluable, public Partitioning {
public:
    Children expressions() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredKeys>::read(access, keys_.get<0>());
    }
    PlanningChildrenView<const Expression> children() const override { return member_view(keys_.get<0>()); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    void Trace(cppgc::Visitor *visitor) const override { Unevaluable::Trace(visitor); Partitioning::Trace(visitor); keys_.Trace(visitor); }
protected:
    using StoredKeys = std::vector<cppgc::Member<const Expression>>;
    using GCBase = std::pair<PreparedOrigin, StoredKeys>;
    static GCBase prepare_base(execution::PlanningOwnerAccess &, Children);
    HashPartitioningLike(execution::PlanningOwnerAccess &access, GCBase &&base) noexcept
        : Unevaluable(access, std::move(base.first)), keys_(std::make_tuple(std::move(base.second))) {}
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
private:
    PlanningFields<StoredKeys> keys_;
};
class HashPartitioning final : public HashPartitioningLike {
    struct GCArgs { GCBase base; std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<HashPartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Children keys, int32_t count) {
        return {{prepare_base(access, std::move(keys)), {count}}};
    }
public:
    HashPartitioning(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : HashPartitioningLike(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const override { return fields_.get<0>(); }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &, ShuffleSpecOptions = {}) const override;
    Expression::Ptr partition_id_expression() const;
    std::string node_name() const override { return "HashPartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { HashPartitioningLike::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<HashPartitioning>::make(access, std::move(children), num_partitions());
    }
    bool same_parameters(const Expression &other) const override {
        return num_partitions() == static_cast<const HashPartitioning &>(other).num_partitions();
    }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(num_partitions()); }
private:
    PlanningFields<int32_t> fields_;
};
struct CoalescedBoundary {
    int32_t start_reducer_index,end_reducer_index;
    bool operator==(const CoalescedBoundary &o) const { return start_reducer_index==o.start_reducer_index && end_reducer_index==o.end_reducer_index; }
};
class CoalescedHashPartitioning final : public HashPartitioningLike {
    using StoredBoundaries = std::vector<std::pair<int32_t, int32_t>>;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const HashPartitioning>, StoredBoundaries> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CoalescedHashPartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const HashPartitioning>, std::vector<CoalescedBoundary>);
public:
    CoalescedHashPartitioning(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    execution::PlanningBorrow<const HashPartitioning> from() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
    std::vector<CoalescedBoundary> partitions() const;
    int32_t num_partitions() const override { return static_cast<int32_t>(fields_.get<1>().size()); }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &, ShuffleSpecOptions = {}) const override;
    std::string node_name() const override { return "CoalescedHashPartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { HashPartitioningLike::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const HashPartitioning>, StoredBoundaries> fields_;
};
class RangePartitioning final : public Unevaluable, public Partitioning {
    using StoredOrdering = std::vector<cppgc::Member<const SortOrder>>;
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredOrdering, StoredChildren, int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<RangePartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &, SortOrder::Ordering, int32_t);
public:
    RangePartitioning(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    SortOrder::Ordering ordering() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredOrdering>::read(access, fields_.get<0>());
    }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    int32_t num_partitions() const override { return fields_.get<2>(); }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &, ShuffleSpecOptions = {}) const override;
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "RangePartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Unevaluable::Trace(visitor); Partitioning::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredOrdering, StoredChildren, int32_t> fields_;
};
class PartitioningCollection final : public Unevaluable, public Partitioning {
    using StoredPartitionings = std::vector<cppgc::Member<const Partitioning>>;
    using StoredChildren = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredPartitionings, StoredChildren, int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<PartitioningCollection>;
    static Prepared prepare(execution::PlanningOwnerAccess &, std::vector<PartitioningPtr>);
public:
    PartitioningCollection(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    std::vector<PartitioningPtr> partitionings() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredPartitionings>::read(access, fields_.get<0>());
    }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    int32_t num_partitions() const override { return fields_.get<2>(); }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &, ShuffleSpecOptions = {}) const override;
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    std::string node_name() const override { return "PartitioningCollection"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Unevaluable::Trace(visitor); Partitioning::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredPartitionings, StoredChildren, int32_t> fields_;
};
class BroadcastPartitioning final : public execution::PlanningHeapObject, public Partitioning {
    struct GCArgs { std::tuple<cppgc::Member<const BroadcastMode>> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<BroadcastPartitioning>;
    static Prepared prepare(execution::PlanningOwnerAccess &, BroadcastMode::Ptr);
public:
    BroadcastPartitioning(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    BroadcastMode::Ptr mode() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); Partitioning::Trace(visitor); fields_.Trace(visitor); }
    int32_t num_partitions() const override { return 1; }
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
private:
    PlanningFields<cppgc::Member<const BroadcastMode>> fields_;
};
class ShuffleSpec : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual ~ShuffleSpec()=default;
    virtual int32_t num_partitions() const=0;
    virtual bool is_compatible_with(const ShuffleSpec &) const=0;
    virtual bool can_create_partitioning() const=0;
    virtual PartitioningPtr create_partitioning(const Expression::Children &) const;
};
class SinglePartitionShuffleSpec final : public execution::PlanningHeapObject, public ShuffleSpec {
    struct GCArgs {};
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<SinglePartitionShuffleSpec>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    SinglePartitionShuffleSpec(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ShuffleSpec::Trace(visitor); }
    static ShuffleSpecPtr instance();
    int32_t num_partitions() const override { return 1; }
    bool is_compatible_with(const ShuffleSpec &other) const override { return other.num_partitions() == 1; }
    bool can_create_partitioning() const override { return false; }
    PartitioningPtr create_partitioning(const Expression::Children &) const override { return SinglePartition::instance(); }
};
class RangeShuffleSpec final : public execution::PlanningHeapObject, public ShuffleSpec {
    struct GCArgs { std::tuple<int32_t, cppgc::Member<const ClusteredDistribution>> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<RangeShuffleSpec>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, int32_t count,
            execution::PlanningBorrow<const ClusteredDistribution> distribution) {
        return {{{count, access.member(distribution)}}};
    }
public:
    RangeShuffleSpec(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const override { return fields_.get<0>(); }
    execution::PlanningBorrow<const ClusteredDistribution> distribution() const {
        return execution::CurrentAccess::get().local(fields_.get<1>());
    }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override { return false; }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ShuffleSpec::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<int32_t, cppgc::Member<const ClusteredDistribution>> fields_;
};
class HashShuffleSpec final : public execution::PlanningHeapObject, public ShuffleSpec {
public:
    using KeyPositions = std::vector<std::set<size_t>>;
    struct KeyPositionFacts { KeyPositions values; };
private:
    struct GCArgs { std::tuple<cppgc::Member<const HashPartitioning>, cppgc::Member<const ClusteredDistribution>, bool,
        std::optional<QualifiedNative<KeyPositionFacts>>> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<HashShuffleSpec>;
    static Prepared prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const HashPartitioning>,
        execution::PlanningBorrow<const ClusteredDistribution>, ShuffleSpecOptions = {});
public:
    HashShuffleSpec(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    execution::PlanningBorrow<const HashPartitioning> partitioning() const {
        return execution::CurrentAccess::get().local(fields_.get<0>());
    }
    execution::PlanningBorrow<const ClusteredDistribution> distribution() const {
        return execution::CurrentAccess::get().local(fields_.get<1>());
    }
    const KeyPositions &hash_key_positions() const;
    int32_t num_partitions() const override { return partitioning()->num_partitions(); }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override;
    PartitioningPtr create_partitioning(const Expression::Children &) const override;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ShuffleSpec::Trace(visitor); fields_.Trace(visitor); }
private:
    bool require_all_cluster_keys_for_co_partition() const { return fields_.get<2>(); }
    mutable PlanningFields<cppgc::Member<const HashPartitioning>, cppgc::Member<const ClusteredDistribution>, bool,
        std::optional<QualifiedNative<KeyPositionFacts>>> fields_;
};
class CoalescedHashShuffleSpec final : public execution::PlanningHeapObject, public ShuffleSpec {
    using StoredBoundaries = std::vector<std::pair<int32_t, int32_t>>;
    struct GCArgs { std::tuple<cppgc::Member<const ShuffleSpec>, StoredBoundaries> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<CoalescedHashShuffleSpec>;
    static Prepared prepare(execution::PlanningOwnerAccess &, ShuffleSpecPtr, std::vector<CoalescedBoundary>);
public:
    CoalescedHashShuffleSpec(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    ShuffleSpecPtr from() const { return execution::CurrentAccess::get().local(fields_.get<0>()); }
    std::vector<CoalescedBoundary> partitions() const;
    int32_t num_partitions() const override { return static_cast<int32_t>(fields_.get<1>().size()); }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override { return false; }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ShuffleSpec::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<cppgc::Member<const ShuffleSpec>, StoredBoundaries> fields_;
};
class ShuffleSpecCollection final : public execution::PlanningHeapObject, public ShuffleSpec {
    using StoredSpecs = std::vector<cppgc::Member<const ShuffleSpec>>;
    struct GCArgs { std::tuple<StoredSpecs> fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ShuffleSpecCollection>;
    static Prepared prepare(execution::PlanningOwnerAccess &, std::vector<ShuffleSpecPtr>);
public:
    ShuffleSpecCollection(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    std::vector<ShuffleSpecPtr> specs() const {
        auto access = execution::CurrentAccess::get();
        return FieldRead<StoredSpecs>::read(access, fields_.get<0>());
    }
    int32_t num_partitions() const override;
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override;
    PartitioningPtr create_partitioning(const Expression::Children &) const override;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); ShuffleSpec::Trace(visitor); fields_.Trace(visitor); }
private:
    PlanningFields<StoredSpecs> fields_;
};
} // namespace cspark::catalyst

namespace cspark::catalyst {
template<> struct NativeQualification<HashShuffleSpec::KeyPositionFacts> {
    // Exact derived positions contain only ordered sets of native size_t indices.
    static HashShuffleSpec::KeyPositionFacts prepare(HashShuffleSpec::KeyPositionFacts value) {
        return value;
    }
    static void validate(const HashShuffleSpec::KeyPositionFacts &) {}
};
}
