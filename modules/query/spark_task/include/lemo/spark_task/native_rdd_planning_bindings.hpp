#pragma once
#include "lemo/common/schema.hpp"
#include "lemo/protocol/native_fragment.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/window/window_exec.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/aggregate/agg_utils.hpp"
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/native_planning/aggregate_state_binding.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/native_planning/hash_contract.hpp"
#include "lemo/native_planning/row_domain_binding.hpp"
#include "lemo/rdd/range_partitioner.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"

namespace lemo {
class NativeRangeShuffleFacts final {
public:
    using Partitioner = rdd::RangePartitioner<std::string>;
    explicit NativeRangeShuffleFacts(Partitioner value)
        : partitioner_(std::make_shared<const Partitioner>(std::move(value))) {}
    const std::shared_ptr<const Partitioner> &partitioner() const { return partitioner_; }
private:
    std::shared_ptr<const Partitioner> partitioner_;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<NativeRangeShuffleFacts> {
    static NativeRangeShuffleFacts prepare(NativeRangeShuffleFacts value) { return value; }
    // The concrete standard-owned Partitioner contains strings and stateless
    // std::less/hash values; no action source, callback or planning object.
    static void validate(const NativeRangeShuffleFacts &value) {
        if(!value.partitioner())throw std::invalid_argument("missing completed Range partitioner");
    }
};
}

namespace lemo {
class NativeHashShuffleBinding;
class NativeHashFacts final {
public:
    NativeHashFacts(const NativeHashFacts &) = default;
    NativeHashFacts(NativeHashFacts &&) noexcept = default;
    const native_physical::NativeHashContract &get() const { return *value_; }
private:
    friend class NativeHashShuffleBinding;
    explicit NativeHashFacts(std::shared_ptr<const native_physical::NativeHashContract> value) noexcept : value_(std::move(value)) {}
    std::shared_ptr<const native_physical::NativeHashContract> value_;
};
} // namespace lemo

namespace lemo::catalyst {
template<> struct NativeQualification<StorageSchema> {
    static StorageSchema prepare(StorageSchema value) { return value; }
    // ColumnField/DataType own only enums, scalar values, strings and recursive
    // value vectors. Qualification adds no schema validity check or new failure.
    static void validate(const StorageSchema &) noexcept {}
};
template<> struct NativeQualification<NativeHashFacts> {
    static NativeHashFacts prepare(NativeHashFacts value) { return value; }
    static void validate(const NativeHashFacts &value) {
        // The exact final class owns this closed physical value, not a provider.
        const auto &contract = value.get().physical_contract();
        for (const auto &type : contract.key_types) NativeQualification<duckdb::LogicalType>::validate(type);
        for (const auto &comparison : contract.comparisons)
            if (comparison.decoded_type) NativeQualification<duckdb::LogicalType>::validate(*comparison.decoded_type);
    }
};
} // namespace lemo::catalyst

namespace lemo {
class NativeBatchPlanningRDD;
class NativeRDDOutputLayout final : public execution::PlanningHeapObject {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Stored = std::tuple<cppgc::Member<const NativeBatchPlanningRDD>, StoredAttributes,
        catalyst::QualifiedNative<StorageSchema>, std::vector<uint32_t>, std::optional<uint32_t>, bool>;
    struct PreparedValues {
        execution::SparkPlan::Attributes attributes;
        StorageSchema schema;
        std::vector<uint32_t> mapping;
        std::optional<uint32_t> row_carrier;
        bool default_storage;
    };
    static PreparedValues prepare_values(execution::PlanningBorrow<const NativeBatchPlanningRDD>, std::optional<StorageSchema>);
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeRDDOutputLayout>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const NativeBatchPlanningRDD>,
        std::optional<StorageSchema> = {});
    static execution::SparkPlan::Attributes actual_attributes(execution::PlanningBorrow<const NativeBatchPlanningRDD>);
public:
    using Ptr = execution::PlanningBorrow<const NativeRDDOutputLayout>;
    NativeRDDOutputLayout(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    static StorageSchema prepare_storage_schema(execution::PlanningBorrow<const NativeBatchPlanningRDD>,
        const std::optional<StorageSchema> & = {});
    execution::PlanningBorrow<const NativeBatchPlanningRDD> owner() const;
    execution::SparkPlan::Attributes business_attributes() const;
    const StorageSchema &storage_schema() const { return std::get<2>(fields_.get<0>()).get(); }
    bool is_default_storage() const { return std::get<5>(fields_.get<0>()); }
    const std::vector<uint32_t> &business_to_storage() const { return std::get<3>(fields_.get<0>()); }
    const std::optional<uint32_t> &row_carrier_ordinal() const { return std::get<4>(fields_.get<0>()); }
    void validate_owner(const NativeBatchPlanningRDD &) const;
    void validate_against_default_schema(const NativeBatchPlanningRDD &) const;
    void validate(const NativeBatchPlanningRDD &, const StorageSchema &) const;
    void validate_native(const NativeBatchPlanningRDD &, duckdb::LogicalOperator &, const NativeRowDomainBinding &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
// Explicit preparation always creates a qualified layout. Consumers retain and
// pass that object; reading its fields never prepares another layout.
NativeRDDOutputLayout::Ptr prepare_native_rdd_output_layout(execution::PlanningBorrow<const NativeBatchPlanningRDD>,
    const std::optional<StorageSchema> & = {});

class NativeHashShuffleBinding final : public execution::PlanningHeapObject {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using NativeHash = catalyst::QualifiedNative<NativeHashFacts>;
    using Stored = std::tuple<int32_t, StoredAttributes, catalyst::QualifiedNative<StorageSchema>,
        std::vector<uint32_t>, std::vector<catalyst::ExprId>, NativeHash>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeHashShuffleBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const catalyst::HashPartitioning>,
        execution::SparkPlan::Attributes, StorageSchema);
public:
    using Ptr = execution::PlanningBorrow<const NativeHashShuffleBinding>;
    NativeHashShuffleBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    // Hash a prepared key once, or prove the raw slot has binary semantics.
    void validate_comparison_domain(duckdb::Connection &, const execution::SparkPlan::Ptr &child) const;
    const native_physical::NativeHashContract &hash() const { return std::get<5>(fields_.get<0>()).get().get(); }
    const std::vector<uint32_t> &input_ordinals() const { return std::get<3>(fields_.get<0>()); }
    const std::vector<catalyst::ExprId> &key_expr_ids() const { return std::get<4>(fields_.get<0>()); }
    void validate(const catalyst::HashPartitioning &, const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    bool matches_key(size_t, const catalyst::AttributeReference &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    execution::SparkPlan::Attributes input() const;
    const StorageSchema &schema() const { return std::get<2>(fields_.get<0>()).get(); }
    catalyst::PlanningFields<Stored> fields_;
};

class NativeSortBinding final : public execution::PlanningHeapObject {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<StoredAttributes, catalyst::QualifiedNative<StorageSchema>, StoredOrdering, StoredOrdering,
        std::vector<std::optional<uint32_t>>, bool, int32_t, cppgc::Member<const NativeRDDOutputLayout>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeSortBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const execution::SortExec>, NativeRDDOutputLayout::Ptr);
public:
    using Ptr = execution::PlanningBorrow<const NativeSortBinding>;
    NativeSortBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::SortOrder::Ordering orders() const;
    NativeRDDOutputLayout::Ptr input_layout() const;
    const std::vector<std::optional<uint32_t>> &input_ordinals() const { return std::get<4>(fields_.get<0>()); }
    void validate(const execution::SortExec &, const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    void revalidate(duckdb::Connection &, const execution::SortExec &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    execution::SparkPlan::Attributes input() const;
    catalyst::SortOrder::Ordering original_orders() const;
    catalyst::PlanningFields<Stored> fields_;
};
enum class NativeCollectTailScope { Candidate, Final };
class NativeCollectTailBinding final : public execution::PlanningHeapObject {
    using Fields = catalyst::PlanningFields<cppgc::Member<const execution::CollectTailExec>, NativeCollectTailScope,
        cppgc::Member<const NativeBatchPlanningRDD>, cppgc::Member<const NativeRDDOutputLayout>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeCollectTailBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::CollectTailExec>,
        NativeCollectTailScope, execution::PlanningBorrow<const NativeBatchPlanningRDD>);
public:
    using Ptr = execution::PlanningBorrow<const NativeCollectTailBinding>;
    NativeCollectTailBinding(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const execution::CollectTailExec> actual() const;
    NativeCollectTailScope scope() const { return fields_.get<1>(); }
    execution::PlanningBorrow<const NativeBatchPlanningRDD> parent() const;
    NativeRDDOutputLayout::Ptr input_layout() const;
    void validate(const execution::CollectTailExec &, const NativeBatchPlanningRDD &) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
enum class NativeCollectLimitScope { Candidate, Final };
class NativeRangeShuffleBinding final : public execution::PlanningHeapObject {
    using Stored = std::tuple<cppgc::Member<const execution::exchange::ShuffleExchangeExec>,
        cppgc::Member<const execution::SortExec>, cppgc::Member<const NativeBatchPlanningRDD>,
        cppgc::Member<const NativeSortBinding>, catalyst::QualifiedNative<NativeRangeShuffleFacts>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeRangeShuffleBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::exchange::ShuffleExchangeExec>,
        execution::PlanningBorrow<const execution::SortExec>, execution::PlanningBorrow<const NativeBatchPlanningRDD>, NativeRangeShuffleFacts);
public:
    using Ptr = execution::PlanningBorrow<const NativeRangeShuffleBinding>;
    NativeRangeShuffleBinding(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const execution::exchange::ShuffleExchangeExec> actual() const;
    execution::PlanningBorrow<const NativeBatchPlanningRDD> parent() const;
    const NativeRangeShuffleFacts::Partitioner &partitioner() const { return *std::get<4>(fields_.get<0>()).get().partitioner(); }
    const std::shared_ptr<const NativeRangeShuffleFacts::Partitioner> &native_partitioner() const { return std::get<4>(fields_.get<0>()).get().partitioner(); }
    std::vector<NativeTopNKey> keys() const;
    void validate() const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    catalyst::PlanningFields<Stored> fields_;
};
class NativeCollectLimitBinding final : public execution::PlanningHeapObject {
    using Stored = std::tuple<cppgc::Member<const execution::CollectLimitExec>, NativeCollectLimitScope,
        std::optional<uint64_t>, uint64_t, cppgc::Member<const NativeRDDOutputLayout>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeCollectLimitBinding>;
    friend class NativeSparkPlanRDDBackend;
    static void validate_source(const execution::CollectLimitExec &, const NativeBatchPlanningRDD &);
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::CollectLimitExec>,
        NativeCollectLimitScope, execution::PlanningBorrow<const NativeBatchPlanningRDD>);
    static void validate_prepared(const execution::CollectLimitExec &, execution::PlanningBorrow<const execution::CollectLimitExec>,
        NativeCollectLimitScope, const std::optional<uint64_t> &, uint64_t, NativeRDDOutputLayout::Ptr, const NativeBatchPlanningRDD &);
public:
    using Ptr = execution::PlanningBorrow<const NativeCollectLimitBinding>;
    NativeCollectLimitBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    NativeCollectLimitScope scope() const { return fields_.get<1>(); }
    int32_t upper_bound() const { return actual()->limit(); }
    int32_t offset() const { return actual()->offset(); }
    const std::optional<uint64_t> &count() const { return fields_.get<2>(); }
    uint64_t skip() const { return fields_.get<3>(); }
    execution::PlanningBorrow<const execution::CollectLimitExec> actual() const;
    NativeRDDOutputLayout::Ptr input_layout() const;
    void validate(const execution::CollectLimitExec &, const NativeBatchPlanningRDD &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    catalyst::PlanningFields<cppgc::Member<const execution::CollectLimitExec>, NativeCollectLimitScope,
        std::optional<uint64_t>, uint64_t, cppgc::Member<const NativeRDDOutputLayout>> fields_;
};
enum class NativeTakeOrderedScope { Candidate, Final };
class NativeTakeOrderedBinding final : public execution::PlanningHeapObject {
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<cppgc::Member<const execution::TakeOrderedAndProjectExec>, NativeTakeOrderedScope,
        std::optional<uint64_t>, uint64_t, cppgc::Member<const NativeRDDOutputLayout>, StoredOrdering, std::vector<uint32_t>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeTakeOrderedBinding>;
    friend class NativeSparkPlanRDDBackend;
    friend class NativeEmptyPlanningRDD;
    static void validate_source(const execution::TakeOrderedAndProjectExec &, const NativeBatchPlanningRDD &);
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec>, NativeTakeOrderedScope,
        execution::PlanningBorrow<const NativeBatchPlanningRDD>);
    static void validate_prepared(const execution::TakeOrderedAndProjectExec &,
        execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec>, NativeTakeOrderedScope,
        const std::optional<uint64_t> &, uint64_t, NativeRDDOutputLayout::Ptr, const catalyst::SortOrder::Ordering &,
        const std::vector<uint32_t> &, const NativeBatchPlanningRDD &);
public:
    using Ptr = execution::PlanningBorrow<const NativeTakeOrderedBinding>;
    NativeTakeOrderedBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    NativeTakeOrderedScope scope() const { return std::get<1>(fields_.get<0>()); }
    execution::PlanningBorrow<const execution::TakeOrderedAndProjectExec> actual() const;
    catalyst::SortOrder::Ordering orders() const;
    const std::vector<uint32_t> &input_ordinals() const { return std::get<6>(fields_.get<0>()); }
    int32_t upper_bound() const { return actual()->limit(); }
    int32_t offset() const { return actual()->offset(); }
    const std::optional<uint64_t> &count() const { return std::get<2>(fields_.get<0>()); }
    uint64_t skip() const { return std::get<3>(fields_.get<0>()); }
    NativeRDDOutputLayout::Ptr input_layout() const;
    execution::SparkPlan::Attributes output_attributes() const;
    void validate(const execution::TakeOrderedAndProjectExec &, const NativeBatchPlanningRDD &) const;
    void revalidate(duckdb::Connection &, const execution::TakeOrderedAndProjectExec &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
enum class NativeLimitScope { Local, Global };
class NativeLimitBinding final : public execution::PlanningHeapObject {
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<cppgc::Member<const execution::BaseLimitExec>, NativeLimitScope, int32_t, int32_t,
        std::optional<uint64_t>, uint64_t, cppgc::Member<const NativeRDDOutputLayout>, StoredOrdering>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeLimitBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, execution::PlanningBorrow<const execution::BaseLimitExec>,
        execution::PlanningBorrow<const NativeBatchPlanningRDD>);
    static void validate_prepared(const execution::BaseLimitExec &, execution::PlanningBorrow<const execution::BaseLimitExec>,
        NativeLimitScope, int32_t, int32_t, const std::optional<uint64_t> &, uint64_t, NativeRDDOutputLayout::Ptr,
        const catalyst::SortOrder::Ordering &, const NativeBatchPlanningRDD &);
public:
    using Ptr = execution::PlanningBorrow<const NativeLimitBinding>;
    NativeLimitBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    NativeLimitScope scope() const { return std::get<1>(fields_.get<0>()); }
    int32_t upper_bound() const { return std::get<2>(fields_.get<0>()); }
    int32_t offset() const { return std::get<3>(fields_.get<0>()); }
    const std::optional<uint64_t> &count() const { return std::get<4>(fields_.get<0>()); }
    uint64_t skip() const { return std::get<5>(fields_.get<0>()); }
    NativeRDDOutputLayout::Ptr input_layout() const;
    catalyst::SortOrder::Ordering required_input_ordering() const;
    void validate(const execution::BaseLimitExec &, const NativeBatchPlanningRDD &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
class NativeAggregatePlanningRDD;
// Query-local certificates for Spark's global single-column DISTINCT path.
// These roles never travel as a Task protocol flag or as aggregate state.
// Legacy names retained for source compatibility. Local/GlobalKeys certify a
// real grouped key/state producer; PartialCount/FinalCount now certify native
// functions over the complete deduplicated argument set, not just COUNT.
enum class NativeCountDistinctRole { None, LocalKeys, GlobalKeys, PartialCount, FinalCount };
class NativeAggregatePhaseBinding final : public execution::PlanningHeapObject {
    friend class NativeAggregatePlanningRDD;
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredNamed = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredAggregates = std::vector<cppgc::Member<const catalyst::AggregateExpression>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using StoredStates = std::vector<cppgc::Member<const NativeAggregateStateBinding>>;
    using Request = execution::aggregate::AggregateExecRequest;
    using StoredRequest = std::tuple<std::optional<StoredExpressions>, bool, std::optional<int32_t>,
        StoredNamed, StoredAggregates, StoredAttributes, int32_t, StoredNamed, cppgc::Member<const execution::SparkPlan>>;
    using Stored = std::tuple<cppgc::Member<const execution::SparkPlan>, bool, StoredOrdering, StoredOrdering,
        StoredRequest, StoredAttributes, catalyst::QualifiedNative<StorageSchema>, cppgc::Member<const NativeRDDOutputLayout>,
        catalyst::AggregateMode, std::vector<uint32_t>, std::vector<uint32_t>, std::vector<uint32_t>,
        StoredAttributes, StoredAttributes, StoredStates, cppgc::Member<const NativeAggregatePlanningRDD>,
        NativeCountDistinctRole, cppgc::Member<const NativeAggregatePlanningRDD>, bool, std::vector<uint32_t>>;
    struct GCArgs { Stored fields; };
    friend struct catalyst::NodeFactory<NativeAggregatePhaseBinding>;
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const execution::aggregate::HashAggregateExec>,
        execution::PlanningBorrow<const NativeBatchPlanningRDD>, NativeRDDOutputLayout::Ptr);
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const execution::aggregate::SortAggregateExec>,
        execution::PlanningBorrow<const NativeBatchPlanningRDD>, NativeRDDOutputLayout::Ptr);
    static GCArgs prepare_actual(execution::PlanningOwnerAccess &, duckdb::Connection &, execution::SparkPlan::Ptr,
        bool, execution::PlanningBorrow<const NativeBatchPlanningRDD>, NativeRDDOutputLayout::Ptr);
    static StoredRequest store_request(execution::PlanningOwnerAccess &, const Request &);
    static Request read_request(execution::PlanningOwnerAccess &, const StoredRequest &);
    static void revalidate_prepared(duckdb::Connection &, const execution::SparkPlan &, execution::SparkPlan::Ptr,
        const std::vector<NativeAggregateStateBinding::Ptr> &, const execution::SparkPlan::Attributes &);
public:
    using Ptr = execution::PlanningBorrow<const NativeAggregatePhaseBinding>;
    NativeAggregatePhaseBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    Request request() const;
    NativeRDDOutputLayout::Ptr input_layout() const;
    std::vector<NativeAggregateStateBinding::Ptr> states() const;
    const std::vector<uint32_t> &group_input_ordinals() const { return std::get<9>(fields_.get<0>()); }
    const std::vector<uint32_t> &buffer_input_ordinals() const { return std::get<10>(fields_.get<0>()); }
    const std::vector<uint32_t> &buffer_output_ordinals() const { return std::get<11>(fields_.get<0>()); }
    catalyst::AggregateMode phase() const { return std::get<8>(fields_.get<0>()); }
    NativeCountDistinctRole distinct_role() const { return std::get<16>(fields_.get<0>()); }
    bool prepared_distinct_input() const {
        return distinct_role() == NativeCountDistinctRole::PartialCount || distinct_role() == NativeCountDistinctRole::FinalCount;
    }
    // Historical accessor name: now also covers single FILTER DISTINCT and
    // non-COUNT regular results. Issued from the actual singleton-safe input,
    // never from an aggregate name or a caller-provided capability flag.
    bool multi_distinct_count_upper() const { return std::get<18>(fields_.get<0>()); }
    // Per function, the current grouping slot that certifies an original-value
    // First(false); UINT32_MAX means absent. Derived only from actual producers.
    const std::vector<uint32_t> &grouping_representatives() const { return std::get<19>(fields_.get<0>()); }
    bool distinct_key_merge() const { return distinct_role() == NativeCountDistinctRole::GlobalKeys; }
    // Actual ordinary Hash route contained in the complete grouping tuple.
    // Never infers a modulo layout from an arbitrary map Partial.
    execution::PlanningBorrow<const catalyst::HashPartitioning> group_hash_partitioning() const;
    bool inherits_group_hash() const;
    execution::PlanningBorrow<const NativeAggregatePlanningRDD> distinct_producer() const;

    void validate(const execution::aggregate::HashAggregateExec &, const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    void validate(const execution::aggregate::SortAggregateExec &, const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    void revalidate(duckdb::Connection &, const execution::aggregate::HashAggregateExec &,
        const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    void revalidate(duckdb::Connection &, const execution::aggregate::SortAggregateExec &,
        const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    bool is_sort_aggregate() const { return std::get<1>(fields_.get<0>()); }
    catalyst::SortOrder::Ordering required_input_ordering() const;
    catalyst::SortOrder::Ordering output_ordering() const;
    execution::PlanningBorrow<const NativeAggregatePlanningRDD> local_partial_producer() const;
    void Trace(cppgc::Visitor *) const override;
private:
    execution::SparkPlan::Ptr actual_plan() const;
    execution::SparkPlan::Attributes input() const;
    execution::SparkPlan::Attributes function_input_buffers() const;
    void validate_actual(const execution::SparkPlan &, const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    void revalidate_actual(duckdb::Connection &, const execution::SparkPlan &,
        const execution::SparkPlan::Attributes &, const StorageSchema &) const;
    catalyst::PlanningFields<Stored> fields_;
};
NativeHashShuffleBinding::Ptr qualify_native_window_group_limit_input(
    const execution::window::WindowGroupLimitExec &, const NativeBatchPlanningRDD &,
    NativeHashShuffleBinding::Ptr sealed_hash = {});
class NativeWindowBinding final : public execution::PlanningHeapObject {
    using StoredOrdering = catalyst::FieldCodec<catalyst::SortOrder::Ordering>::Stored;
    struct GCArgs { std::tuple<cppgc::Member<const execution::window::WindowExec>,
        cppgc::Member<const NativeRDDOutputLayout>, cppgc::Member<const NativeHashShuffleBinding>, StoredOrdering> fields; };
    friend struct catalyst::NodeFactory<NativeWindowBinding>;
    friend class NativeSparkPlanRDDBackend;
    static void validate_source(const execution::window::WindowExec &, const NativeBatchPlanningRDD &);
    static GCArgs prepare(execution::PlanningOwnerAccess &, duckdb::Connection &,
        execution::PlanningBorrow<const execution::window::WindowExec>,
        execution::PlanningBorrow<const NativeBatchPlanningRDD>);
    static void validate_prepared(const execution::window::WindowExec &,
        execution::PlanningBorrow<const execution::window::WindowExec>, NativeRDDOutputLayout::Ptr,
        NativeHashShuffleBinding::Ptr, const NativeBatchPlanningRDD &);
    static void revalidate_prepared(duckdb::Connection &, const execution::window::WindowExec &,
        execution::PlanningBorrow<const execution::window::WindowExec>, NativeRDDOutputLayout::Ptr,
        NativeHashShuffleBinding::Ptr);
public:
    using Ptr = execution::PlanningBorrow<const NativeWindowBinding>;
    NativeWindowBinding(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    static std::vector<uint32_t> global_ntile_counts(const execution::window::WindowExec &);
    static bool global_ntile_order_matches(duckdb::Connection &, const execution::window::WindowExec &,
        const NativeRankContract &);
    execution::PlanningBorrow<const execution::window::WindowExec> actual() const;
    NativeRDDOutputLayout::Ptr input_layout() const;
    NativeHashShuffleBinding::Ptr hash_binding() const;
    bool direct_hash_input() const;
    catalyst::SortOrder::Ordering orders() const;
    void validate(const execution::window::WindowExec &, const NativeBatchPlanningRDD &) const;
    void revalidate(duckdb::Connection &, const execution::window::WindowExec &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    catalyst::PlanningFields<cppgc::Member<const execution::window::WindowExec>,
        cppgc::Member<const NativeRDDOutputLayout>, cppgc::Member<const NativeHashShuffleBinding>, StoredOrdering> fields_;
};
} // namespace lemo
