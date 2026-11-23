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
using PartitioningPtr=std::shared_ptr<const Partitioning>;
using ShuffleSpecPtr=std::shared_ptr<const ShuffleSpec>;
struct ShuffleSpecOptions { bool require_all_cluster_keys_for_co_partition=true; };
class Distribution {
public:
    virtual ~Distribution()=default;
    virtual std::optional<int32_t> required_num_partitions() const=0;
    virtual PartitioningPtr create_partitioning(int32_t) const=0;
};
class UnspecifiedDistribution final : public Distribution {
public:
    std::optional<int32_t> required_num_partitions() const override { return {}; }
    PartitioningPtr create_partitioning(int32_t) const override;
};
class AllTuples final : public Distribution {
public:
    std::optional<int32_t> required_num_partitions() const override { return 1; }
    PartitioningPtr create_partitioning(int32_t) const override;
};
class ClusteredDistribution final : public Distribution {
public:
    ClusteredDistribution(Expression::Children clustering,bool require_all_cluster_keys=false,
        std::optional<int32_t> required_num_partitions={});
    const Expression::Children &clustering() const { return clustering_; }
    bool require_all_cluster_keys() const { return require_all_; }
    bool are_all_cluster_keys_matched(const Expression::Children &) const;
    std::optional<int32_t> required_num_partitions() const override { return required_; }
    PartitioningPtr create_partitioning(int32_t) const override;
private:
    const Expression::Children clustering_;
    const bool require_all_;
    const std::optional<int32_t> required_;
};
class OrderedDistribution final : public Distribution {
public:
    explicit OrderedDistribution(SortOrder::Ordering ordering);
    const SortOrder::Ordering &ordering() const { return ordering_; }
    bool are_all_cluster_keys_matched(const Expression::Children &) const;
    std::optional<int32_t> required_num_partitions() const override { return {}; }
    PartitioningPtr create_partitioning(int32_t) const override;
private: const SortOrder::Ordering ordering_;
};
// Planning mode identity only. The source InternalRow transforms are owned by
// the complete native Task/backend adapter, not implemented in this library.
class BroadcastMode {
public:
    using Ptr=std::shared_ptr<const BroadcastMode>;
    virtual ~BroadcastMode()=default;
    virtual Ptr canonicalized() const=0;
    bool operator==(const BroadcastMode &other) const;
protected:
    virtual bool same_parameters(const BroadcastMode &) const=0;
};
class IdentityBroadcastMode final : public BroadcastMode {
public:
    static Ptr instance();
    Ptr canonicalized() const override { return instance(); }
protected: bool same_parameters(const BroadcastMode &) const override { return true; }
};
class BroadcastDistribution final : public Distribution {
public:
    explicit BroadcastDistribution(BroadcastMode::Ptr mode);
    const BroadcastMode::Ptr &mode() const { return mode_; }
    std::optional<int32_t> required_num_partitions() const override { return 1; }
    PartitioningPtr create_partitioning(int32_t) const override;
private: const BroadcastMode::Ptr mode_;
};
class Partitioning {
public:
    virtual ~Partitioning()=default;
    virtual int32_t num_partitions() const=0;
    virtual bool satisfies(const Distribution &) const final;
    virtual ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const;
    bool operator==(const Partitioning &) const;
protected:
    virtual bool satisfies0(const Distribution &) const;
    virtual bool same_partitioning_parameters(const Partitioning &) const=0;
};
class UnknownPartitioning final : public Partitioning {
public:
    explicit UnknownPartitioning(int32_t count):count_(count) {}
    int32_t num_partitions() const override { return count_; }
protected: bool same_partitioning_parameters(const Partitioning &p) const override { return count_==p.num_partitions(); }
private:const int32_t count_;
};
class RoundRobinPartitioning final : public Partitioning {
public:
    explicit RoundRobinPartitioning(int32_t count):count_(count) {}
    int32_t num_partitions() const override { return count_; }
protected: bool same_partitioning_parameters(const Partitioning &p) const override { return count_==p.num_partitions(); }
private:const int32_t count_;
};
class SinglePartition final : public Partitioning {
public:
    static PartitioningPtr instance();
    int32_t num_partitions() const override { return 1; }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const override;
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override { return true; }
};
class HashPartitioningLike : public Unevaluable, public Partitioning {
public:
    const Children &expressions() const { return keys_; }
    const Children &children() const override { return keys_; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
protected:
    explicit HashPartitioningLike(Children keys);
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
private: const Children keys_;
};
class HashPartitioning final : public HashPartitioningLike {
public:
    HashPartitioning(Children keys,int32_t count):HashPartitioningLike(std::move(keys)),count_(count) {}
    int32_t num_partitions() const override { return count_; }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const override;
    // Native hash/positive-modulo expression provider remains unported.
    Expression::Ptr partition_id_expression() const;
    std::string node_name() const override { return "HashPartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children children) const override { return std::make_shared<HashPartitioning>(std::move(children),count_); }
    bool same_parameters(const Expression &e) const override { return count_==static_cast<const HashPartitioning &>(e).count_; }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(count_); }
private:const int32_t count_;
};
struct CoalescedBoundary {
    int32_t start_reducer_index,end_reducer_index;
    bool operator==(const CoalescedBoundary &o) const { return start_reducer_index==o.start_reducer_index && end_reducer_index==o.end_reducer_index; }
};
class CoalescedHashPartitioning final : public HashPartitioningLike {
public:
    CoalescedHashPartitioning(std::shared_ptr<const HashPartitioning> from,std::vector<CoalescedBoundary> partitions);
    const auto &from() const { return from_; }
    const auto &partitions() const { return partitions_; }
    int32_t num_partitions() const override { return static_cast<int32_t>(partitions_.size()); }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const override;
    std::string node_name() const override { return "CoalescedHashPartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:const std::shared_ptr<const HashPartitioning> from_;const std::vector<CoalescedBoundary> partitions_;
};
class RangePartitioning final : public Unevaluable, public Partitioning {
public:
    RangePartitioning(SortOrder::Ordering ordering,int32_t count);
    const SortOrder::Ordering &ordering() const { return ordering_; }
    const Children &children() const override { return children_; }
    int32_t num_partitions() const override { return count_; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const override;
    std::string node_name() const override { return "RangePartitioning"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &e) const override { return count_==static_cast<const RangePartitioning &>(e).count_; }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(count_); }
private:const SortOrder::Ordering ordering_;const Children children_;const int32_t count_;
};
class PartitioningCollection final : public Unevaluable, public Partitioning {
public:
    explicit PartitioningCollection(std::vector<PartitioningPtr> partitionings);
    const auto &partitionings() const { return partitionings_; }
    const Children &children() const override { return children_; }
    int32_t num_partitions() const override { return count_; }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    ShuffleSpecPtr create_shuffle_spec(const ClusteredDistribution &,ShuffleSpecOptions options={}) const override;
    std::string node_name() const override { return "PartitioningCollection"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:const std::vector<PartitioningPtr> partitionings_;const Children children_;const int32_t count_;
};
class BroadcastPartitioning final : public Partitioning {
public:
    explicit BroadcastPartitioning(BroadcastMode::Ptr mode);
    const BroadcastMode::Ptr &mode() const { return mode_; }
    int32_t num_partitions() const override { return 1; }
protected:
    bool satisfies0(const Distribution &) const override;
    bool same_partitioning_parameters(const Partitioning &) const override;
private:const BroadcastMode::Ptr mode_;
};
class ShuffleSpec {
public:
    virtual ~ShuffleSpec()=default;
    virtual int32_t num_partitions() const=0;
    virtual bool is_compatible_with(const ShuffleSpec &) const=0;
    virtual bool can_create_partitioning() const=0;
    virtual PartitioningPtr create_partitioning(const Expression::Children &) const;
};
class SinglePartitionShuffleSpec final : public ShuffleSpec {
public:
    static ShuffleSpecPtr instance();
    int32_t num_partitions() const override { return 1; }
    bool is_compatible_with(const ShuffleSpec &other) const override { return other.num_partitions()==1; }
    bool can_create_partitioning() const override { return false; }
    PartitioningPtr create_partitioning(const Expression::Children &) const override { return SinglePartition::instance(); }
};
class RangeShuffleSpec final : public ShuffleSpec {
public:
    RangeShuffleSpec(int32_t count,ClusteredDistribution distribution):count_(count),distribution_(std::move(distribution)) {}
    int32_t num_partitions() const override { return count_; }
    const ClusteredDistribution &distribution() const { return distribution_; }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override { return false; }
private:const int32_t count_;const ClusteredDistribution distribution_;
};
class HashShuffleSpec final : public ShuffleSpec {
public:
    using KeyPositions=std::vector<std::set<size_t>>;
    HashShuffleSpec(std::shared_ptr<const HashPartitioning>,ClusteredDistribution,ShuffleSpecOptions options={});
    const auto &partitioning() const { return partitioning_; }
    const ClusteredDistribution &distribution() const { return distribution_; }
    const KeyPositions &hash_key_positions() const;
    int32_t num_partitions() const override { return partitioning_->num_partitions(); }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override;
    PartitioningPtr create_partitioning(const Expression::Children &) const override;
private:
    const std::shared_ptr<const HashPartitioning> partitioning_;const ClusteredDistribution distribution_;const ShuffleSpecOptions options_;
    mutable std::once_flag positions_once_;mutable KeyPositions positions_;
};
class CoalescedHashShuffleSpec final : public ShuffleSpec {
public:
    CoalescedHashShuffleSpec(ShuffleSpecPtr from,std::vector<CoalescedBoundary> partitions);
    const auto &from() const { return from_; }
    const auto &partitions() const { return partitions_; }
    int32_t num_partitions() const override { return static_cast<int32_t>(partitions_.size()); }
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override { return false; }
private:const ShuffleSpecPtr from_;const std::vector<CoalescedBoundary> partitions_;
};
class ShuffleSpecCollection final : public ShuffleSpec {
public:
    explicit ShuffleSpecCollection(std::vector<ShuffleSpecPtr> specs);
    const auto &specs() const { return specs_; }
    int32_t num_partitions() const override;
    bool is_compatible_with(const ShuffleSpec &) const override;
    bool can_create_partitioning() const override;
    PartitioningPtr create_partitioning(const Expression::Children &) const override;
private:const std::vector<ShuffleSpecPtr> specs_;
};
} // namespace cspark::catalyst
