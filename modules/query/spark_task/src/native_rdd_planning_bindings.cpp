#include "partial_group_rows.hpp"
#include "partial_shuffle_bytes.hpp"
#include "lemo/spark_task/native_rdd_compilation_reuse.hpp"
#include <unordered_map>
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/catalyst_bound_value_window.hpp"
#include "lemo/execution/sample_exec.hpp"
#include "lemo/execution/generate_exec.hpp"
#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/catalyst/expressions/nth_value.hpp"
#include "lemo/spark_task/completed_subquery.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/spark_task/metrics.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "native_rdd_compile_internal.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_aggregate_window.hpp"
#include "lemo/duckdb/types.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/native_planning/state.hpp"
#include "lemo/native_planning/distribution.hpp"
#include "lemo/native_planning/range.hpp"
#include "lemo/rdd/coalesced_partitioner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/window/window_group_limit_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/logical_operator.hpp>
#include <algorithm>
#include <limits>
namespace lemo {
namespace {
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
using execution::native_rdd::same_attributes;
using execution::native_rdd::same_key_reference;
std::vector<uint32_t> hash_ordinals(const c::HashPartitioning &partitioning,
        const e::SparkPlan::Attributes &input, const StorageSchema &schema) {
    require(partitioning.num_partitions()>0 && partitioning.num_partitions()<=4096,
        "native Hash bucket count outside physical contract");
    require(!partitioning.expressions().empty() && input.size()==schema.size(),"native Hash requires keys and exact input schema");
    c::AttributeSeq attributes(input);
    std::vector<uint32_t> result;
    for (const auto &expression:partitioning.expressions()) {
        const auto key=c::CurrentAccess::get().cast<const c::AttributeReference>(expression);
        require(key && key->deterministic(),"native Hash requires deterministic AttributeReference keys");
        const auto ordinal=attributes.index_of(key->expr_id());
        require(ordinal>=0 && same_key_reference(*key,*input[size_t(ordinal)]),"native Hash key does not match its actual input occurrence");
        const auto &attribute=input[size_t(ordinal)];const auto type=attribute->data_type();
        switch(type.id()) {
        case d::LogicalTypeId::BOOLEAN: case d::LogicalTypeId::TINYINT: case d::LogicalTypeId::SMALLINT:
        case d::LogicalTypeId::INTEGER: case d::LogicalTypeId::BIGINT: case d::LogicalTypeId::UTINYINT:
        case d::LogicalTypeId::USMALLINT: case d::LogicalTypeId::UINTEGER: case d::LogicalTypeId::UBIGINT:
        case d::LogicalTypeId::FLOAT: case d::LogicalTypeId::DOUBLE: case d::LogicalTypeId::DECIMAL:
        case d::LogicalTypeId::DATE: case d::LogicalTypeId::TIME: case d::LogicalTypeId::TIMESTAMP:
        case d::LogicalTypeId::VARCHAR: case d::LogicalTypeId::BLOB:
        case d::LogicalTypeId::UUID: case d::LogicalTypeId::TIMESTAMP_TZ: break;
        default: throw std::invalid_argument("native Hash key type is not qualified for binary scalar routing");
        }
        const auto annotations=attribute->type_annotations();
        require((!annotations || (annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null())) &&
            (type.id()!=d::LogicalTypeId::VARCHAR || d::StringType::GetCollation(type).empty()),
            "native Hash key annotations/collation are not qualified for binary scalar routing");
        require(decode_duckdb_type(schema[size_t(ordinal)].type).EqualsIncludingCollation(type) &&
            (schema[size_t(ordinal)].nullable || !attribute->nullable()),"native Hash storage key schema differs from actual input");
        result.push_back(uint32_t(ordinal));
    }
    return result;
}
std::vector<c::ExprId> hash_expr_ids(const c::HashPartitioning &partitioning) {
    std::vector<c::ExprId> ids;
    for (const auto &key:partitioning.expressions()) ids.push_back(c::CurrentAccess::get().cast<const c::AttributeReference>(key)->expr_id());
    return ids;
}
native_physical::NativeHashContract hash_contract(const e::SparkPlan::Attributes &input,const std::vector<uint32_t> &ordinals) {
    std::vector<d::LogicalType> types;
    for (auto ordinal:ordinals)
        types.push_back(c::NativeQualification<d::LogicalType>::prepare(input.at(ordinal)->data_type()));
    return native_physical::NativeHashContract(std::move(types));
}
c::SortOrder::Ordering bind_sort_orders(d::Connection &connection, const e::SortExec &sort) {
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(sort.child()->output()));
    c::SortOrder::Ordering result;
    for(const auto &key:sort.sort_order()) {
        const auto qualified=key->native_binding()?key:compiler.bind_order(key);
        auto compiled=compiler.compile_order(*qualified);
        if (const auto attribute=c::CurrentAccess::get().cast<const c::AttributeReference>(key->child())) {
            const c::AttributeSeq attributes(sort.child()->output());
            const auto ordinal=attributes.index_of(attribute->expr_id());
            require(ordinal>=0 && same_key_reference(*attribute,*sort.child()->output()[size_t(ordinal)]),
                "native Sort key differs from actual child occurrence");
            // PushCollation may wrap a VARCHAR in a same-type function. Type
            // equality alone cannot certify the EP's direct-slot OrderSpec.
            const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(compiled.expression.get());
            require(reference && reference->Index()==d::idx_t(ordinal) &&
                reference->GetReturnType().EqualsIncludingCollation(sort.child()->output()[size_t(ordinal)]->data_type()),
                "native Sort attribute ordering requires an unchanged direct input slot");
        }
        result.push_back(qualified);
    }
    return result;
}
std::vector<std::optional<uint32_t>> sort_ordinals(const e::SortExec &sort) {
    c::AttributeSeq attributes(sort.child()->output());
    std::vector<std::optional<uint32_t>> result;
    for(const auto &key:sort.sort_order()) {
        const auto attribute=c::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
        if(!attribute) { result.push_back({});continue; }
        const auto position=attributes.index_of(attribute->expr_id());
        require(position>=0 && same_key_reference(*attribute,*sort.child()->output()[size_t(position)]),
            "native Sort key differs from actual child occurrence");
        result.push_back(uint32_t(position));
    }
    return result;
}
} // namespace

NativeHashShuffleBinding::GCArgs NativeHashShuffleBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const c::HashPartitioning> partitioning, e::SparkPlan::Attributes input, StorageSchema schema) {
    auto ordinals = hash_ordinals(*partitioning, input, schema);
    auto ids = hash_expr_ids(*partitioning);
    auto contract = std::make_shared<const native_physical::NativeHashContract>(hash_contract(input, ordinals));
    auto stored_input = c::FieldCodec<e::SparkPlan::Attributes>::store(access, input);
    auto stored_schema = c::qualify_native(std::move(schema));
    auto native_hash = c::qualify_native(NativeHashFacts(std::move(contract)));
    return {{partitioning->num_partitions(), std::move(stored_input), std::move(stored_schema),
        std::move(ordinals), std::move(ids), std::move(native_hash)}};
}
NativeHashShuffleBinding::NativeHashShuffleBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::SparkPlan::Attributes NativeHashShuffleBinding::input() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<1>(fields_.get<0>()));
}
void NativeHashShuffleBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeHashShuffleBinding::validate_comparison_domain(d::Connection &connection,
        const e::SparkPlan::Ptr &child) const {
    const auto attributes = input();
    const auto &types = hash().physical_contract().key_types;
    for (size_t i = 0; i < types.size(); ++i) {
        const auto &type = types[i];
        if (type.id() != d::LogicalTypeId::VARCHAR) continue;
        // A Project may already have materialized the comparison key. Require
        // its actual expression lineage, even for an intermediate aggregate.
        if (native_prepared_group_key(connection, attributes.at(input_ordinals().at(i)), child)) continue;
        // An unannotated VARCHAR can still inherit default_collation.
        // Use the same DuckDB collation preparation as GROUP BY and equality.
        auto prepared = prepare_native_grouping_key(connection, d::make_uniq<d::BoundReferenceExpression>(type, 0));
        const auto *slot = dynamic_cast<const d::BoundReferenceExpression *>(prepared.key.get());
        require(!prepared.requires_representative && slot && slot->Index() == 0 &&
            slot->GetReturnType().EqualsIncludingCollation(type),
            "native Hash requires a prepared binary key for the effective collation");
    }
}
void NativeHashShuffleBinding::validate(const c::HashPartitioning &partitioning,
        const e::SparkPlan::Attributes &current_input, const StorageSchema &current_schema) const {
    const auto original_input = input();
    require(current_input.size() == original_input.size() && current_schema == schema() &&
        partitioning.num_partitions() == std::get<0>(fields_.get<0>()),
        "native Hash binding schema/partition count differs from its sealed input");
    for (size_t i = 0; i < current_input.size(); ++i)
        require(current_input[i] && current_input[i]->fast_equals(*original_input[i]), "native Hash binding input occurrence differs");
    auto ordinals = hash_ordinals(partitioning, current_input, current_schema);
    auto ids = hash_expr_ids(partitioning);
    auto expected = hash_contract(current_input, ordinals);
    require(input_ordinals() == ordinals && key_expr_ids() == ids && hash().equals(expected),
        "native Hash binding keys/family differ from sealed contract");
}
bool NativeHashShuffleBinding::matches_key(size_t index, const c::AttributeReference &reference) const {
    return index < input_ordinals().size() && reference.expr_id() == key_expr_ids()[index] &&
        same_key_reference(reference, *input().at(input_ordinals()[index]));
}

NativeSortBinding::GCArgs NativeSortBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::SortExec> sort, NativeRDDOutputLayout::Ptr layout) {
    require(bool(layout), "native Sort requires its prepared input layout");
    layout->validate_owner(*layout->owner());
    StorageSchema schema = layout->storage_schema();
    auto input = sort->child()->output();
    require(same_attributes(input, layout->business_attributes()),
        "native Sort prepared layout differs from actual input attributes");
    auto original = sort->sort_order();
    auto orders = bind_sort_orders(connection, *sort);
    auto ordinals = sort_ordinals(*sort);
    auto stored_input = c::FieldCodec<e::SparkPlan::Attributes>::store(access, input);
    auto stored_original = c::FieldCodec<c::SortOrder::Ordering>::store(access, original);
    auto stored_orders = c::FieldCodec<c::SortOrder::Ordering>::store(access, orders);
    return {{std::move(stored_input), c::qualify_native(std::move(schema)), std::move(stored_original),
        std::move(stored_orders), std::move(ordinals), sort->global(), sort->test_spill_frequency(), access.member(layout)}};
}
NativeSortBinding::NativeSortBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::SparkPlan::Attributes NativeSortBinding::input() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<0>(fields_.get<0>()));
}
NativeRDDOutputLayout::Ptr NativeSortBinding::input_layout() const {
    return e::CurrentAccess::get().local(std::get<7>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeSortBinding::original_orders() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeSortBinding::orders() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<3>(fields_.get<0>()));
}
void NativeSortBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeSortBinding::validate(const e::SortExec &sort, const e::SparkPlan::Attributes &current_input,
        const StorageSchema &schema) const {
    StartupTrace trace_timing("master", "native_region.sort_validate");
    const auto original_input = input(); const auto original = original_orders();
    require(same_attributes(original_input, current_input) && same_attributes(original_input, sort.child()->output()) &&
        std::get<1>(fields_.get<0>()).get() == schema && std::get<5>(fields_.get<0>()) == sort.global() &&
        std::get<6>(fields_.get<0>()) == sort.test_spill_frequency() && original.size() == sort.sort_order().size(),
        "native Sort certificate differs from actual child/schema/Sort identity");
    for (size_t i = 0; i < original.size(); ++i)
        require(original[i]->fast_equals(*sort.sort_order()[i]), "native Sort certificate key/ordering identity differs");
}
void NativeSortBinding::revalidate(d::Connection &connection, const e::SortExec &sort) const {
    const auto previous = orders();
    require(sort.sort_order().size() == previous.size(), "native Sort certificate ordering width differs");
    const auto current = bind_sort_orders(connection, sort);
    for (size_t i = 0; i < previous.size(); ++i)
        require(current[i]->fast_equals(*previous[i]), "native Sort ordering qualification differs from frozen certificate");
}

namespace {
void require_range_declaration(e::PlanningBorrow<const e::exchange::ShuffleExchangeExec> exchange,
        e::PlanningBorrow<const e::SortExec> sort, NativeBatchPlanningRDD::Ptr parent,
        const NativeRangeShuffleFacts &facts) {
    const auto range=exchange?e::CurrentAccess::get().cast<const c::RangePartitioning>(exchange->output_partitioning()):
        e::PlanningBorrow<const c::RangePartitioning>{};
    require(range && sort && sort->global() && parent &&
        sort->child()->fast_equals(*exchange) &&
        (exchange->child()->fast_equals(*parent->region()) || exchange->child()->execute()==parent) &&
        same_attributes(exchange->output(),parent->region()->output()) &&
        range->num_partitions()>0 && range->num_partitions()<=4096 &&
        facts.partitioner()->ascending() && facts.partitioner()->num_partitions()<=range->num_partitions(),
        "native Range binding requires its actual source, Sort and completed RangePartitioner");
    const auto orders=sort->sort_order(),partition_orders=range->ordering();
    require(!orders.empty() && orders.size()==partition_orders.size(),"Range partition ordering width differs from actual Sort");
    for(size_t i=0;i<orders.size();++i)require(orders[i]->fast_equals(*partition_orders[i]) &&
        bool(e::CurrentAccess::get().cast<const c::AttributeReference>(orders[i]->child())),
        "Range partition ordering differs from its direct Sort key");
}
}
NativeRangeShuffleBinding::GCArgs NativeRangeShuffleBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::exchange::ShuffleExchangeExec> exchange,
        e::PlanningBorrow<const e::SortExec> sort, NativeBatchPlanningRDD::Ptr parent, NativeRangeShuffleFacts facts) {
    require_range_declaration(exchange,sort,parent,facts);
    auto session=parent->services()->open_compile_session();require(bool(session),"Range ordering compilation session unavailable");
    const auto layout=prepare_native_rdd_output_layout(parent);
    auto binding=c::NodeFactory<NativeSortBinding>::make(access,session->connection(),sort,layout);
    for(const auto &ordinal:binding->input_ordinals())require(ordinal.has_value(),"Range sampling requires direct ordering slots");
    return {{access.member(exchange),access.member(sort),access.member(parent),access.member(binding),c::qualify_native(std::move(facts))}};
}
e::PlanningBorrow<const e::exchange::ShuffleExchangeExec> NativeRangeShuffleBinding::actual() const {
    return e::CurrentAccess::get().local(std::get<0>(fields_.get<0>()));
}
NativeBatchPlanningRDD::Ptr NativeRangeShuffleBinding::parent() const {
    return e::CurrentAccess::get().local(std::get<2>(fields_.get<0>()));
}
std::vector<NativeTopNKey> NativeRangeShuffleBinding::keys() const {
    const auto binding=e::CurrentAccess::get().local(std::get<3>(fields_.get<0>()));
    const auto orders=binding->orders();const auto layout=binding->input_layout();
    layout->validate_owner(*parent());
    std::vector<NativeTopNKey> result;
    for(size_t i=0;i<orders.size();++i) {
        const auto ordinal=binding->input_ordinals().at(i);
        require(ordinal && *ordinal<layout->business_to_storage().size(),"Range key no longer names its original child occurrence");
        const auto storage=layout->business_to_storage().at(*ordinal);
        require(native_range_type(layout->business_attributes().at(*ordinal)->data_type()),
            "Range key comparison is unsupported");
        result.push_back({storage,!orders[i]->direction().is_ascending(),orders[i]->null_ordering().is_nulls_first()});
    }
    return result;
}
void NativeRangeShuffleBinding::validate() const {
    const auto sort=e::CurrentAccess::get().local(std::get<1>(fields_.get<0>()));
    require_range_declaration(actual(),sort,parent(),std::get<4>(fields_.get<0>()).get());
    e::CurrentAccess::get().local(std::get<3>(fields_.get<0>()))->validate(*sort,parent()->region()->output(),
        prepare_native_rdd_output_schema(*parent()));
    (void)keys();
}

e::SparkPlan::Attributes NativeRDDOutputLayout::actual_attributes(e::PlanningBorrow<const NativeBatchPlanningRDD> owner) {
    auto access = e::CurrentAccess::get();
    if (const auto topk = access.cast<const NativeTakeOrderedPlanningRDD>(owner)) {
        const auto actual = access.cast<const e::TakeOrderedAndProjectExec>(owner->region());
        require(actual && topk->phase_binding(), "native TakeOrdered layout requires its actual phase owner");
        topk->phase_binding()->validate(*actual, *topk->parent());
        return topk->phase_binding()->output_attributes();
    }
    if (const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(owner)) {
        if (const auto actual = shuffle->take_ordered_origin()) {
            const auto producer = access.cast<const NativeTakeOrderedPlanningRDD>(shuffle->parent());
            require(producer && producer->phase_binding()->scope() == NativeTakeOrderedScope::Candidate &&
                owner->region()->fast_equals(*actual) && owner->get_num_partitions() == 1 &&
                shuffle->handle()->num_partitions() == 1 && !shuffle->hash_binding() &&
                dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
                shuffle->dependency()->rdd() == producer->native_core() && producer->services() == owner->services() &&
                producer->context() == owner->context(), "native TakeOrdered layout internal Shuffle owner differs");
            shuffle->handle()->validate(shuffle->dependency());
            producer->phase_binding()->validate(*actual, *producer->parent());
            return actual_attributes(producer);
        }
    }
    if (const auto tail = access.cast<const NativeCollectTailPlanningRDD>(owner)) {
        const auto actual = access.cast<const e::CollectTailExec>(owner->region());
        require(actual && tail->phase_binding(), "Tail layout lost its actual phase");
        tail->phase_binding()->validate(*actual, *tail->parent());
    }
    return owner->region()->output();
}
NativeRDDOutputLayout::PreparedValues NativeRDDOutputLayout::prepare_values(
        e::PlanningBorrow<const NativeBatchPlanningRDD> owner, std::optional<StorageSchema> storage) {
    require(bool(owner), "native output preparation requires its actual RDD owner");
    auto access = e::CurrentAccess::get();
    StartupTrace trace_timing("master", "native_region.layout_prepare");
    auto attributes = actual_attributes(owner);
    StorageSchema schema; std::vector<uint32_t> mapping; std::optional<uint32_t> row_carrier;
    if (attributes.empty()) {
        const auto narrow = access.cast<const NativeNarrowPlanningRDD>(owner);
        const auto project = ::lemo::native_project_view(owner->region());
        // This is the expected storage layout of an actual zero-field RDD,
        // not permission to fabricate rows. The compiler must still issue a
        // NativeRowDomainBinding for the exact native root before sealing it.
        const bool narrow_rows = narrow &&
            ((project && project->project_list().empty()) ||
             access.cast<const e::ExpandExec>(owner->region()) ||
             access.cast<const e::GenerateExec>(owner->region()) ||
             access.cast<const e::SampleExec>(owner->region()) ||
             access.cast<const e::FilterExec>(owner->region()) ||
             access.cast<const e::BaseLimitExec>(owner->region()) ||
             access.cast<const e::SortExec>(owner->region()));
        require(bool(find_native_one_row_input(*owner)) || narrow_rows ||
            access.cast<const NativeEmptyPlanningRDD>(owner) ||
            access.cast<const NativeUnionPlanningRDD>(owner) ||
            access.cast<const NativeCoalescedPlanningRDD>(owner) ||
            access.cast<const NativeCollectLimitPlanningRDD>(owner) ||
            access.cast<const NativeCollectTailPlanningRDD>(owner) ||
            access.cast<const NativeTakeOrderedPlanningRDD>(owner) ||
            access.cast<const NativeShuffledPlanningRDD>(owner) ||
            access.cast<const NativeLocalTablePlanningRDD>(owner) ||
            access.cast<const NativeBroadcastJoinPlanningRDD>(owner) ||
            access.cast<const NativeCartesianMapPlanningRDD>(owner) ||
            access.cast<const NativeCartesianPlanningRDD>(owner),
            "native zero-column output requires an actual supported row-domain owner");
        schema = {{1, "__native_rdd_row_domain", {StorageTypeId::BigInt}, false}};
        require(!storage || *storage == schema, "native zero-column storage differs from canonical row carrier layout");
        row_carrier = 0;
    } else {
        if (storage) {
            validate_storage_schema(*storage);
            require(storage->size() == attributes.size(), "native RDD storage output width differs from physical output");
            for (size_t i = 0; i < attributes.size(); ++i)
                require((*storage)[i].type == native_boundary_storage_type(attributes[i]->data_type()) &&
                    (!attributes[i]->nullable() || (*storage)[i].nullable),
                    "native RDD storage output type/nullability differs from physical output");
            schema = std::move(*storage);
        } else for (const auto &attribute : attributes) {
            const auto name = "__native_rdd_slot_" + std::to_string(schema.size() + 1);
            schema.push_back({uint32_t(schema.size() + 1), name,
                native_boundary_storage_type(attribute->data_type()), attribute->nullable()});
        }
        for (uint32_t i = 0; i < attributes.size(); ++i) mapping.push_back(i);
    }
    validate_storage_schema(schema);
    return {std::move(attributes), std::move(schema), std::move(mapping), row_carrier, !storage.has_value()};
}
NativeRDDOutputLayout::GCArgs NativeRDDOutputLayout::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const NativeBatchPlanningRDD> owner, std::optional<StorageSchema> storage) {
    auto values = prepare_values(owner, std::move(storage));
    auto attributes = c::FieldCodec<e::SparkPlan::Attributes>::store(access, values.attributes);
    return {{access.member(owner), std::move(attributes), c::qualify_native(std::move(values.schema)),
        std::move(values.mapping), values.row_carrier, values.default_storage}};
}
StorageSchema NativeRDDOutputLayout::prepare_storage_schema(e::PlanningBorrow<const NativeBatchPlanningRDD> owner,
        const std::optional<StorageSchema> &storage) {
    auto values = prepare_values(owner, storage);
    auto qualified = c::qualify_native(std::move(values.schema));
    return qualified.get();
}
NativeRDDOutputLayout::NativeRDDOutputLayout(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::PlanningBorrow<const NativeBatchPlanningRDD> NativeRDDOutputLayout::owner() const {
    return e::CurrentAccess::get().local(std::get<0>(fields_.get<0>()));
}
e::SparkPlan::Attributes NativeRDDOutputLayout::business_attributes() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<1>(fields_.get<0>()));
}
void NativeRDDOutputLayout::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeRDDOutputLayout::validate_owner(const NativeBatchPlanningRDD &actual_owner) const {
    const auto local_owner = owner();
    require(local_owner == actual_owner.self() && same_attributes(actual_attributes(local_owner), business_attributes()),
        "native output layout differs from actual RDD owner/physical schema");
}
void NativeRDDOutputLayout::validate_against_default_schema(const NativeBatchPlanningRDD &actual_owner) const {
    // Preparing the default schema already verifies the actual phase and
    // materializes its output. Use that same output for this owner check.
    const auto current = actual_owner.self();
    auto values = prepare_values(current, std::nullopt);
    auto schema = c::qualify_native(std::move(values.schema));
    StartupTrace trace_timing("master", "native_region.layout_validate");
    require(owner() == current && same_attributes(values.attributes, business_attributes()) &&
        schema.get() == storage_schema(), "native output layout differs from actual RDD owner/physical schema");
}
void NativeRDDOutputLayout::validate(const NativeBatchPlanningRDD &actual_owner, const StorageSchema &schema) const {
    StartupTrace trace_timing("master", "native_region.layout_validate");
    validate_owner(actual_owner);
    const auto &stored = storage_schema();
    require(&schema == &stored || schema == stored, "native output layout differs from actual RDD owner/physical schema");
}
void NativeRDDOutputLayout::validate_native(const NativeBatchPlanningRDD &actual_owner, d::LogicalOperator &root,
        const NativeRowDomainBinding &proof) const {
    validate(actual_owner, storage_schema()); proof.validate(root);
    require(proof.carries_zero_column_rows() == bool(row_carrier_ordinal()) && root.types.size() == storage_schema().size(),
        "native output layout differs from actual retained row domain");
    if (row_carrier_ordinal()) require(*row_carrier_ordinal() == 0 && root.types[0] == d::LogicalType::BIGINT && business_to_storage().empty(),
        "native row carrier is not its canonical private slot");
    const auto attributes = business_attributes();
    for (size_t i = 0; i < attributes.size(); ++i)
        require(business_to_storage()[i] < root.types.size() &&
            root.types[business_to_storage()[i]].EqualsIncludingCollation(attributes[i]->data_type()),
            "native output business mapping differs from physical attributes");
    for (size_t i = 0; i < storage_schema().size(); ++i)
        require(storage_schema()[i].type == native_boundary_storage_type(root.types[i]),
            "native output carrier type differs from sealed storage schema");
}
struct NativeRDDCompilationReuseScope::Impl {
    struct Input {
        execution::PlanningObjectIdentity boundary, owner;
        std::optional<StorageSchema> schema;
        NativeRDDRegionInputRole role;
    };
    struct Compilation {
        execution::PlanningObjectIdentity owner;
        StorageSchema schema;
        std::vector<Input> inputs;
        std::shared_ptr<const TaskComputationBase> computation;
        uint32_t source_port;
        std::vector<NativeRDDTaskPortBinding> ports;
        execution::PlanningRoot<const NativeRDDOutputLayout> layout;
    };
    std::vector<Compilation> compilations;
    std::optional<execution::PlanningObjectIdentity> direct_root;

};
thread_local NativeRDDCompilationReuseScope *NativeRDDCompilationReuseScope::active_ = nullptr;
void NativeRDDCompilationReuseScope::request_direct_output(const NativeBatchPlanningRDD &root) {
    impl_->direct_root = e::CurrentAccess::get().identity_key(root.self());
}
bool NativeRDDCompilationReuseScope::wants_direct_output(const NativeBatchPlanningRDD &root) {
    return active_ && active_->impl_->direct_root &&
        e::CurrentAccess::get().matches_identity(*active_->impl_->direct_root, root.self());
}
bool NativeRDDCompilationReuseScope::find_compilation(const NativeRDDRegionSelection &selection,
        const StorageSchema &schema, NativeRDDCompiledRegion &result) {
    for (const auto &input : selection.inputs)
        if (input.prepared_layout) (void)prepare_native_rdd_input_layout(input);
    if (!active_) return false;
    auto access = e::CurrentAccess::get();
    for (const auto &entry : active_->impl_->compilations) {
        if (entry.schema != schema || !access.matches_identity(entry.owner, selection.root) ||
            entry.inputs.size() != selection.inputs.size()) continue;
        bool same = true;
        for (size_t i = 0; i < entry.inputs.size(); ++i) {
            const auto &saved = entry.inputs[i]; const auto &input = selection.inputs[i];
            if (saved.schema != input.storage_schema || saved.role != input.role ||
                !access.matches_identity(saved.boundary, input.boundary) ||
                !access.matches_identity(saved.owner, input.owner)) { same = false; break; }
        }
        if (!same) continue;
        result = {entry.computation, entry.source_port, entry.ports, access.borrow(entry.layout)};
        log_planning_decision("native_region", "compile_reuse", [](LogRecord &) {});
        return true;
    }
    return false;
}
void NativeRDDCompilationReuseScope::publish_compilation(const NativeRDDRegionSelection &selection,
        const StorageSchema &schema, const NativeRDDCompiledRegion &result) {
    if (!active_ || !result.output_layout || active_->impl_->compilations.size() >= 512) return;
    auto access = e::CurrentAccess::get();
    std::vector<Impl::Input> inputs;
    for (const auto &input : selection.inputs)
        inputs.push_back({access.identity_key(input.boundary), access.identity_key(input.owner), input.storage_schema, input.role});
    active_->impl_->compilations.push_back({access.identity_key(selection.root), schema, std::move(inputs),
        result.computation, result.source_port, result.ports, access.export_root(result.output_layout)});
}
NativeRDDCompilationReuseScope::NativeRDDCompilationReuseScope()
    : impl_(std::make_unique<Impl>()), previous_(active_) {
    (void)e::CurrentAccess::get().frame_stamp();
    active_ = this;
}
NativeRDDCompilationReuseScope::~NativeRDDCompilationReuseScope() {
    if (active_ != this) std::terminate();
    active_ = previous_;
}
NativeRDDOutputLayout::Ptr prepare_native_rdd_output_layout(e::PlanningBorrow<const NativeBatchPlanningRDD> owner,
        const std::optional<StorageSchema> &schema) {
    StartupTrace trace_timing("master", "native_region.output_layout");
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<NativeRDDOutputLayout>::make(access, owner, schema);
}

StorageSchema prepare_native_rdd_output_schema(const NativeBatchPlanningRDD &rdd,const std::optional<StorageSchema> &storage_schema) {
    return NativeRDDOutputLayout::prepare_storage_schema(rdd.self(),storage_schema);
}

NativeRDDOutputLayout::Ptr prepare_native_rdd_input_layout(const NativeRDDRegionInput &input) {
    require(bool(input.owner), "native input layout requires its actual RDD owner");
    if (!input.prepared_layout) return prepare_native_rdd_output_layout(input.owner, input.storage_schema);
    const auto layout = input.prepared_layout;
    if (input.storage_schema) layout->validate(*input.owner, *input.storage_schema);
    else {
        require(layout->is_default_storage(), "native default input cannot consume an undeclared storage override");
        layout->validate_owner(*input.owner);
    }
    return layout;
}


namespace {
NativeLimitBounds collect_bounds(const e::CollectLimitExec &node,NativeCollectLimitScope scope) {
    NativeLimitBounds bounds;
    if(scope==NativeCollectLimitScope::Candidate)bounds.count=uint64_t(node.limit());
    else {bounds.skip=uint64_t(node.offset());if(node.limit()>=0)bounds.count=uint64_t(std::max<int64_t>(int64_t(node.limit())-node.offset(), 0));}
    return bounds;
}
void require_collect_child(const e::CollectLimitExec &node,const NativeBatchPlanningRDD &parent) {
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()),
        "native Collect parent differs from actual child computation");
}

void require_take_ordered_child(const e::TakeOrderedAndProjectExec &node, const NativeBatchPlanningRDD &parent,
        const e::SparkPlan::Attributes &input) {
    require(node.child()->fast_equals(*parent.region()) && same_attributes(input, parent.region()->output()),
        "native TakeOrdered parent differs from actual child computation");
}
std::vector<uint32_t> take_ordered_ordinals(const e::TakeOrderedAndProjectExec &node,
        const e::SparkPlan::Attributes &input) {
    const c::AttributeSeq attributes(input);
    std::vector<uint32_t> result;
    for(const auto &key:node.sort_order()) {
        const auto reference=c::CurrentAccess::get().cast<const c::AttributeReference>(key->child());
        const auto ordinal=reference?attributes.index_of(reference->expr_id()):-1;
        require(ordinal>=0 && same_key_reference(*reference,*input[size_t(ordinal)]),
            "native TakeOrdered requires unchanged direct AttributeReference keys");
        result.push_back(uint32_t(ordinal));
    }
    return result;
}
c::SortOrder::Ordering bind_take_ordered(d::Connection &connection, const e::TakeOrderedAndProjectExec &node,
        const e::SparkPlan::Attributes &input, const std::vector<uint32_t> &ordinals) {
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq(input));
    c::SortOrder::Ordering result;
    const auto keys = node.sort_order();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto &key = keys[i];
        const auto qualified = key->native_binding() ? key : compiler.bind_order(key);
        const auto bound=compiler.compile_order(*qualified);
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(bound.expression.get());
        require(reference && reference->Index()==ordinals[i] && reference->GetReturnType().EqualsIncludingCollation(
            input[ordinals[i]]->data_type()),"native TakeOrdered ordering requires unchanged native input slots");
        result.push_back(qualified);
    }
    return result;
}
NativeLimitBounds take_ordered_bounds(const e::TakeOrderedAndProjectExec &node,NativeTakeOrderedScope scope) {
    require(node.limit()>=0 && node.offset()>=0,"native TakeOrdered bounds are outside this increment");
    NativeLimitBounds result;result.skip=scope==NativeTakeOrderedScope::Final?uint64_t(node.offset()):0;
    result.count=uint64_t(std::max<int64_t>(int64_t(node.limit())-int64_t(result.skip), 0));return result;
}

} // namespace

NativeCollectLimitBinding::GCArgs NativeCollectLimitBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::CollectLimitExec> node, NativeCollectLimitScope scope,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    if (node->limit() >= 0) require_native_metrics_full_input(node->child());
    auto actual = access.cast<const e::CollectLimitExec>(clone_native_region(node));
    const auto bounds = collect_bounds(*node, scope);
    auto layout = prepare_native_rdd_output_layout(parent);
    validate_prepared(*node, actual, scope, bounds.count, bounds.skip, layout, *parent);
    return {{access.member(actual), scope, bounds.count, bounds.skip, access.member(layout)}};
}
NativeCollectLimitBinding::NativeCollectLimitBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
e::PlanningBorrow<const e::CollectLimitExec> NativeCollectLimitBinding::actual() const {
    return e::CurrentAccess::get().local(fields_.get<0>());
}
NativeRDDOutputLayout::Ptr NativeCollectLimitBinding::input_layout() const {
    return e::CurrentAccess::get().local(fields_.get<4>());
}
void NativeCollectLimitBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeCollectLimitBinding::validate(const e::CollectLimitExec &node, const NativeBatchPlanningRDD &parent) const {
    validate_prepared(node, actual(), scope(), count(), skip(), input_layout(), parent);
}
void NativeCollectLimitBinding::validate_prepared(const e::CollectLimitExec &node,
        e::PlanningBorrow<const e::CollectLimitExec> actual, NativeCollectLimitScope scope,
        const std::optional<uint64_t> &count, uint64_t skip, NativeRDDOutputLayout::Ptr layout,
        const NativeBatchPlanningRDD &parent) {
    StartupTrace trace_timing("master", "native_region.collect_limit_validate");
    require(node.fast_equals(*actual) && node.offset() >= 0 &&
        (node.limit() >= 0 || (node.limit() == -1 && node.offset() > 0)),
        "native Collect immutable phase or supported bounds differ");
    layout->validate_against_default_schema(parent);
    require(same_attributes(node.output(), parent.region()->output()), "native Collect phase actual input output differs");
    const auto shuffle = dynamic_cast<const NativeShuffledPlanningRDD *>(&parent);
    if (scope == NativeCollectLimitScope::Candidate) {
        require(node.limit() > 0 && parent.get_num_partitions() > 1, "native Collect Candidate requires positive multi-input bound");
        require_collect_child(node, parent);
    } else if (shuffle && (shuffle->collect_origin() || shuffle->take_ordered_origin() || shuffle->tail_origin())) {
        require(shuffle->collect_origin() && shuffle->collect_origin()->fast_equals(node) && parent.get_num_partitions() == 1 &&
            shuffle->handle()->num_partitions() == 1 && dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()),
            "native Collect Final requires its actual internal Single Shuffle");
        shuffle->handle()->validate(shuffle->dependency());
        if (node.limit() > 0) {
            auto access = e::CurrentAccess::get();
            const auto candidate = access.cast<const NativeCollectLimitPlanningRDD>(shuffle->parent());
            require(candidate && candidate->phase_binding()->scope() == NativeCollectLimitScope::Candidate,
                "native Collect Final internal Shuffle has no Candidate");
            candidate->phase_binding()->validate(node, *candidate->parent());
        } else require_collect_child(node, *shuffle->parent());
    } else {
        require(parent.get_num_partitions() == 1, "native Collect direct Final requires one actual partition");
        require_collect_child(node, parent);
    }
    const auto current = collect_bounds(node, scope);
    require(current.count == count && current.skip == skip, "native Collect phase normalized bounds changed");
}

NativeTakeOrderedBinding::GCArgs NativeTakeOrderedBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::TakeOrderedAndProjectExec> node, NativeTakeOrderedScope scope,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    require_native_metrics_full_input(node->child());
    const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(parent);
    // Only the exact detached origin of our internal Shuffle can supply
    // an existing witness. An ordinary single-partition parent cannot.
    const auto candidate = scope == NativeTakeOrderedScope::Final && shuffle && shuffle->take_ordered_origin() == node
        ? access.cast<const NativeTakeOrderedPlanningRDD>(shuffle->parent())
        : e::PlanningBorrow<const NativeTakeOrderedPlanningRDD>{};
    const bool reuse = candidate && candidate->phase_binding()->actual() == node;
    // The direct parent's region is already detached. Keep a fresh TopK
    // root, and validate the original node against both this copy and its
    // parent below. A Final above an internal Shuffle has a different input.
    auto actual = node;
    if (!reuse) {
        const bool internal = scope == NativeTakeOrderedScope::Final && shuffle &&
            (shuffle->collect_origin() || shuffle->take_ordered_origin() || shuffle->tail_origin());
        actual = access.cast<const e::TakeOrderedAndProjectExec>(
            internal ? clone_native_region(node) : native_rdd_compile_detail::copy_unary_region(node, *parent));
    }
    const auto bounds = take_ordered_bounds(*node, scope);
    auto layout = prepare_native_rdd_output_layout(parent);
    const auto input = node->child()->output();
    auto ordinals = take_ordered_ordinals(*node, input);
    auto orders = bind_take_ordered(connection, *node, input, ordinals);
    validate_prepared(*node, actual, scope, bounds.count, bounds.skip, layout, orders, ordinals, *parent);
    if (scope == NativeTakeOrderedScope::Final) {
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(node->child()->output()));
        for (const auto &project : node->project_list()) (void)compiler.compile(completed_native_subqueries(project));
    }
    auto stored_orders = c::FieldCodec<c::SortOrder::Ordering>::store(access, orders);
    return {{access.member(actual), scope, bounds.count, bounds.skip, access.member(layout), std::move(stored_orders), std::move(ordinals)}};
}
NativeTakeOrderedBinding::NativeTakeOrderedBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::PlanningBorrow<const e::TakeOrderedAndProjectExec> NativeTakeOrderedBinding::actual() const {
    return e::CurrentAccess::get().local(std::get<0>(fields_.get<0>()));
}
NativeRDDOutputLayout::Ptr NativeTakeOrderedBinding::input_layout() const {
    return e::CurrentAccess::get().local(std::get<4>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeTakeOrderedBinding::orders() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<5>(fields_.get<0>()));
}
e::SparkPlan::Attributes NativeTakeOrderedBinding::output_attributes() const {
    return scope() == NativeTakeOrderedScope::Candidate ? actual()->child()->output() : actual()->output();
}
void NativeTakeOrderedBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeTakeOrderedBinding::validate(const e::TakeOrderedAndProjectExec &node, const NativeBatchPlanningRDD &parent) const {
    validate_prepared(node, actual(), scope(), count(), skip(), input_layout(), orders(), input_ordinals(), parent);
}
void NativeTakeOrderedBinding::validate_prepared(const e::TakeOrderedAndProjectExec &node,
        e::PlanningBorrow<const e::TakeOrderedAndProjectExec> actual, NativeTakeOrderedScope scope,
        const std::optional<uint64_t> &count, uint64_t skip, NativeRDDOutputLayout::Ptr layout,
        const c::SortOrder::Ordering &orders, const std::vector<uint32_t> &ordinals, const NativeBatchPlanningRDD &parent) {
    StartupTrace trace_timing("master", "native_region.topk_validate");
    require(node.fast_equals(*actual) &&
        node.limit() > 0 && node.offset() >= 0 && node.offset() < node.limit() && parent.get_num_partitions() > 0,
        "native TakeOrdered immutable phase or supported bounds differ");
    const auto bounds = take_ordered_bounds(node, scope);
    const auto input = node.child()->output();
    require(bounds.count == count && bounds.skip == skip && take_ordered_ordinals(node, input) == ordinals &&
        orders.size() == node.sort_order().size(), "native TakeOrdered phase bounds/order changed");
    layout->validate_against_default_schema(parent);
    require(same_attributes(layout->business_attributes(), input),
        "native TakeOrdered phase requires complete actual child output");
    const auto shuffle = dynamic_cast<const NativeShuffledPlanningRDD *>(&parent);
    if (scope == NativeTakeOrderedScope::Candidate) {
        require(parent.get_num_partitions() > 1, "native TakeOrdered Candidate requires multiple actual partitions");
        require_take_ordered_child(node, parent, input);
    } else if (shuffle && (shuffle->collect_origin() || shuffle->take_ordered_origin() || shuffle->tail_origin())) {
        require(shuffle->take_ordered_origin() && shuffle->take_ordered_origin()->fast_equals(node) &&
            parent.get_num_partitions() == 1 && shuffle->handle()->num_partitions() == 1 &&
            dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()),
            "native TakeOrdered Final requires its actual internal Single Shuffle");
        auto access = e::CurrentAccess::get();
        const auto candidate = access.cast<const NativeTakeOrderedPlanningRDD>(shuffle->parent());
        require(candidate && candidate->phase_binding()->scope() == NativeTakeOrderedScope::Candidate,
            "native TakeOrdered Final requires its actual Candidate producer");
        candidate->phase_binding()->validate(node, *candidate->parent());
    } else {
        require(parent.get_num_partitions() == 1, "native TakeOrdered Final requires one actual partition");
        require_take_ordered_child(node, parent, input);
    }
}
void NativeTakeOrderedBinding::revalidate(d::Connection &connection, const e::TakeOrderedAndProjectExec &node) const {
    require(node.fast_equals(*actual()), "native TakeOrdered ordering actual owner changed");
    const auto input = node.child()->output();
    const auto current = bind_take_ordered(connection, node, input, take_ordered_ordinals(node, input));
    const auto previous = orders();
    require(current.size() == previous.size(), "native TakeOrdered native ordering width changed");
    for (size_t i = 0; i < previous.size(); ++i)
        require(current[i]->fast_equals(*previous[i]), "native TakeOrdered native ordering qualification changed");
}

NativeLimitBinding::GCArgs NativeLimitBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::BaseLimitExec> node, e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    if (node->limit() >= 0 && !native_local_limit_metrics(*node))
        require_native_metrics_full_input(node->child());
    auto actual = access.cast<const e::BaseLimitExec>(clone_native_region(node));
    const auto global = access.cast<const e::GlobalLimitExec>(node);
    const auto scope = global ? NativeLimitScope::Global : NativeLimitScope::Local;
    const auto upper = node->limit(); const auto offset = global ? global->offset() : 0;
    const auto bounds = native_limit_bounds(*node);
    auto layout = prepare_native_rdd_output_layout(parent);
    auto ordering = node->child()->output_ordering();
    validate_prepared(*node, actual, scope, upper, offset, bounds.count, bounds.skip, layout, ordering, *parent);
    auto stored_order = c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering);
    return {{access.member(actual), scope, upper, offset, bounds.count, bounds.skip, access.member(layout), std::move(stored_order)}};
}
NativeLimitBinding::NativeLimitBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
NativeRDDOutputLayout::Ptr NativeLimitBinding::input_layout() const {
    return e::CurrentAccess::get().local(std::get<6>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeLimitBinding::required_input_ordering() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<7>(fields_.get<0>()));
}
void NativeLimitBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeLimitBinding::validate(const e::BaseLimitExec &node, const NativeBatchPlanningRDD &parent) const {
    auto access = e::CurrentAccess::get();
    validate_prepared(node, access.local(std::get<0>(fields_.get<0>())), scope(), upper_bound(), offset(), count(), skip(),
        input_layout(), required_input_ordering(), parent);
}
void NativeLimitBinding::validate_prepared(const e::BaseLimitExec &node,
        e::PlanningBorrow<const e::BaseLimitExec> actual, NativeLimitScope scope, int32_t upper, int32_t offset,
        const std::optional<uint64_t> &count, uint64_t skip, NativeRDDOutputLayout::Ptr layout,
        const c::SortOrder::Ordering &ordering, const NativeBatchPlanningRDD &parent) {
    const auto global = dynamic_cast<const e::GlobalLimitExec *>(&node);
    const auto local = dynamic_cast<const e::LocalLimitExec *>(&node);
    require((global || local) && node.fast_equals(*actual) && node.limit() == upper && (global ? global->offset() : 0) == offset,
        "native Limit differs from immutable actual phase");
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(), parent.region()->output()) &&
        same_attributes(node.output(), parent.region()->output()), "native Limit parent/output differs from actual physical child");
    layout->validate_against_default_schema(parent);
    require(e::exchange::ValidateRequirements::validate_node(node), "native Limit has unmet physical requirements");
    if (local) require(scope == NativeLimitScope::Local && node.limit() >= 0, "native LocalLimit requires a nonnegative bound");
    else require(scope == NativeLimitScope::Global && parent.get_num_partitions() == 1 &&
        node.child()->output_partitioning()->satisfies(*node.required_child_distribution()[0]),
        "native GlobalLimit requires its actual single-partition AllTuples domain");
    const auto current = native_limit_bounds(node);
    require(current.count == count && current.skip == skip, "native Limit normalized bounds changed");
    const auto order = node.child()->output_ordering();
    require(order.size() == ordering.size(), "native Limit input ordering changed");
    for (size_t i = 0; i < order.size(); ++i) require(order[i]->fast_equals(*ordering[i]), "native Limit input ordering changed");
}


namespace {
template<class T> e::aggregate::AggregateExecRequest aggregate_request_fields(const T &node) {
    return {node.required_child_distribution_expressions(), node.is_streaming(), node.num_shuffle_partitions(),
        node.grouping_expressions(), node.aggregate_expressions(), node.aggregate_attributes(), node.initial_input_buffer_offset(),
        node.result_expressions(), node.child()};
}
e::aggregate::AggregateExecRequest aggregate_request(const e::SparkPlan &node) {
    if (const auto hash = dynamic_cast<const e::aggregate::HashAggregateExec *>(&node)) return aggregate_request_fields(*hash);
    return aggregate_request_fields(static_cast<const e::aggregate::SortAggregateExec &>(node));
}

e::PlanningBorrow<const NativeBatchPlanningRDD> ordering_only_input(
        e::PlanningBorrow<const NativeBatchPlanningRDD> input) {
    auto access=e::CurrentAccess::get();
    while (const auto sorted=access.cast<const NativeNarrowPlanningRDD>(input)) {
        // A Project/Filter is an actual boundary, not an ordering wrapper.
        // Callers that require a local aggregate producer must still find it.
        if (!access.cast<const e::SortExec>(sorted->region())) break;
        const auto source=sorted->parent();
        require(source &&
            sorted->context()==source->context() && sorted->services()==source->services() &&
            same_attributes(sorted->region()->output(),source->region()->output()) &&
            prepare_native_rdd_output_schema(*sorted)==prepare_native_rdd_output_schema(*source) &&
            *sorted->region()->output_partitioning()==*source->region()->output_partitioning(),
            "native aggregate requires exact ordering-only input wrappers");
        const auto dependencies=sorted->dependencies();
        const auto dependency=dependencies->size()==1 ?
            std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) : nullptr;
        require(dependency && typeid(*dependency)==typeid(rdd::OneToOneDependency<d::DataChunk>) &&
            dependency->rdd_node()==source->native_core(),"native aggregate Sort input lost its actual OneToOne dependency");
        const auto parts=sorted->partitions(), parent_parts=source->partitions();
        require(parts->size()==parent_parts->size(),"native aggregate Sort input changed its partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(parts->at(i)==parent_parts->at(i) && parts->at(i)->index()==int32_t(i) &&
                dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native aggregate Sort input changed its actual parent partition mapping");
        input=source;
    }
    return input;
}
void validate_local_final_domain(const e::PlanningBorrow<const NativeBatchPlanningRDD> &,
    const e::PlanningBorrow<const NativeAggregatePlanningRDD> &,NativeCountDistinctRole,
    const std::vector<e::PlanningBorrow<const c::NamedExpression>> &);
e::PlanningBorrow<const c::HashPartitioning> aggregate_group_hash(
        const NativeBatchPlanningRDD &parent, const c::Expression::Children &groups) {
    auto access=e::CurrentAccess::get();
    std::function<e::PlanningBorrow<const c::HashPartitioning>(c::PartitioningPtr)> find;
    find=[&](c::PartitioningPtr value)->e::PlanningBorrow<const c::HashPartitioning> {
        if(const auto collection=access.cast<const c::PartitioningCollection>(value)) {
            for(const auto &child:collection->partitionings())if(const auto hash=find(child))return hash;
            return {};
        }
        const auto hash=access.cast<const c::HashPartitioning>(value);
        if(!hash || hash->num_partitions()!=parent.get_num_partitions() || hash->expressions().empty())return {};
        for(const auto &route:hash->expressions())
            if(std::none_of(groups.begin(),groups.end(),[&](const auto &group){return route->semantic_equals(*group);}))return {};
        return hash;
    };
    return find(parent.region()->output_partitioning());
}
e::PlanningBorrow<const NativeAggregatePlanningRDD> global_distinct_keys_producer(
        const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent,bool local_group_final=false) {
    auto access = e::CurrentAccess::get();
    const auto ordered_input=ordering_only_input(parent);
    const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(ordered_input);
    const auto producer = access.cast<const NativeAggregatePlanningRDD>(shuffle ? shuffle->parent() : ordered_input);
    require(producer && producer->context() == parent->context() && producer->services() == parent->services() &&
        producer->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys &&
        !producer->phase_binding()->group_input_ordinals().empty() &&
        same_attributes(parent->region()->output(), producer->region()->output()),
        "DISTINCT global keys require their actual local key producer");
    if (shuffle) {
        const auto hash = access.cast<const c::HashPartitioning>(shuffle->routing_partitioning());
        require(hash && shuffle->hash_binding() && hash->num_partitions() == shuffle->handle()->num_partitions(),
            "DISTINCT keys require their actual complete Hash Shuffle");
        shuffle->handle()->validate(shuffle->dependency());
        shuffle->hash_binding()->validate(*hash, producer->region()->output(), shuffle->input_schema());
        const auto produced=producer->region()->output();
        for(size_t i=0;i<shuffle->hash_binding()->input_ordinals().size();++i) {
            const auto ordinal=shuffle->hash_binding()->input_ordinals()[i];
            require(ordinal<producer->phase_binding()->group_input_ordinals().size(),
                "group merge Hash route references an aggregate buffer");
            const auto key=access.cast<const c::AttributeReference>(produced.at(ordinal));
            require(key && shuffle->hash_binding()->matches_key(i,*key),"group merge Hash route identity differs");
        }
    } else if(local_group_final) {
        const auto &phase=*producer->phase_binding();
        const auto request=phase.request();
        require(phase.phase()==c::AggregateMode::Partial &&
            (!phase.states().empty() || request.aggregate_expressions.empty()),
            "local grouped Final requires its actual state or key-only Partial producer");
        if(parent->get_num_partitions()>1) {
            const c::Expression::Children groups(request.grouping_expressions.begin(),request.grouping_expressions.end());
            require(bool(aggregate_group_hash(*parent,groups)),
                "local grouped Final requires its actual Hash route within complete grouping keys");
        }
        validate_local_final_domain(parent,producer,NativeCountDistinctRole::GlobalKeys,request.grouping_expressions);
    } else {
        require(access.cast<const c::SinglePartition>(parent->region()->output_partitioning()) && parent->get_num_partitions() == 1,
            "local DISTINCT keys require an actual Single input domain");
    }
    return producer;
}
void validate_distinct_producer(NativeCountDistinctRole role,
        const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent,
        const e::PlanningBorrow<const NativeAggregatePlanningRDD> &producer,bool local_group_final=false) {
    if (role == NativeCountDistinctRole::GlobalKeys) {
        require(global_distinct_keys_producer(parent,local_group_final) == producer, "DISTINCT local key producer changed");
    } else if (role == NativeCountDistinctRole::PartialCount) {
        const auto actual = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(ordering_only_input(parent));
        require(actual && actual == producer && actual->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            !actual->phase_binding()->group_input_ordinals().empty(), "DISTINCT COUNT lost its complete deduplicated key input");
        const auto source = actual->phase_binding()->input_layout()->owner();
        validate_distinct_producer(NativeCountDistinctRole::GlobalKeys, source, actual->phase_binding()->distinct_producer(),true);
    } else if (role == NativeCountDistinctRole::FinalCount) {
        require(producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::PartialCount,
            "DISTINCT Final lost its actual prepared COUNT Partial");
        validate_distinct_producer(NativeCountDistinctRole::PartialCount, producer->parent(), producer->phase_binding()->distinct_producer());
    }
}
// The native First used by RewriteDistinctAggregates is order-dependent in
// isolation. It is safe here only after the *actual* lower aggregate has made
// (business keys, NULL distinct keys, gid=0) a globally unique row.
bool rewritten_first_input(d::Connection &connection,
        const e::aggregate::AggregateExecRequest &request,
        const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent) {
    auto access = e::CurrentAccess::get();
    auto source = parent;
    std::vector<c::ExprId> computed_columns;
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source)) {
        if (const auto project = access.cast<const e::ProjectExec>(narrow->region())) {
            const c::AttributeSeq visible(narrow->parent()->region()->output());
            for (const auto &expression : project->project_list()) {
                const auto column = access.cast<const c::AttributeReference>(expression);
                const auto ordinal = column ? visible.index_of(column->expr_id()) : -1;
                if (ordinal < 0 || !same_key_reference(*column,*visible[size_t(ordinal)]))
                    computed_columns.push_back(expression->expr_id());
            }
        } else if (!(access.cast<const e::SortExec>(narrow->region()) ||
                     access.cast<const e::FilterExec>(narrow->region())) ||
                   !same_attributes(narrow->region()->output(),narrow->parent()->region()->output())) return false;
        source = narrow->parent();
    }
    const auto inner = access.cast<const NativeAggregatePlanningRDD>(source);
    if (!inner) return false;
    const auto binding = inner->phase_binding();
    e::PlanningBorrow<const NativeAggregatePlanningRDD> partial;
    if (binding->phase() == c::AggregateMode::Final) {
        partial = binding->local_partial_producer();
        if (!partial) {
            const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(inner->parent());
            if (shuffle) partial = access.cast<const NativeAggregatePlanningRDD>(shuffle->parent());
        }
    } else if (binding->distinct_key_merge()) {
        partial = binding->distinct_producer();
    }
    if (!partial) return false;
    const auto owner = native_expand_input(*partial->parent());
    const auto expand = owner ? access.cast<const e::ExpandExec>(owner->region()) : e::PlanningBorrow<const e::ExpandExec>{};
    if (!expand) return false;
    const auto lower = binding->request();
    const auto keys = lower.grouping_expressions.size(), groups = request.grouping_expressions.size();
    if (keys <= groups + 1) return false;
    const c::AttributeSeq original_output(inner->region()->output());
    const auto carries_key = [&](const c::Expression::Ptr &key) {
        const auto named = access.cast<const c::NamedExpression>(key);
        if (named && std::find(computed_columns.begin(),computed_columns.end(),named->expr_id()) != computed_columns.end()) return false;
        const auto ordinal = named ? original_output.index_of(named->expr_id()) : -1;
        if (ordinal < 0 || size_t(ordinal) >= lower.result_expressions.size()) return false;
        c::Expression::Ptr result = lower.result_expressions[size_t(ordinal)];
        while (const auto alias = access.cast<const c::Alias>(result)) result = alias->child();
        return access.cast<const c::AttributeReference>(result) && result->semantic_equals(*key);
    };
    for (size_t i = 0; i < groups; ++i)
        if (!request.grouping_expressions[i]->semantic_equals(*lower.grouping_expressions[i]) ||
            !carries_key(lower.grouping_expressions[i])) return false;
    const c::AttributeSeq input(parent->region()->output());
    const auto gid = lower.grouping_expressions.back()->to_attribute();
    if (input.index_of(gid->expr_id()) < 0 || !carries_key(gid)) return false;
    if (gid->data_type() != d::LogicalType::INTEGER || gid->nullable()) return false;
    const c::AttributeSeq expanded(expand->output());
    std::vector<size_t> slots;
    for (size_t i = 0; i < keys; ++i) {
        const auto slot = expanded.index_of(lower.grouping_expressions[i]->expr_id());
        if (slot < 0) return false;
        slots.push_back(size_t(slot));
    }
    size_t regular_rows = 0;
    for (const auto &row : expand->projections()) {
        if (row.size() != expanded.size()) return false;
        const auto id = access.cast<const c::Literal>(row[slots.back()]);
        if (!id || id->data_type() != d::LogicalType::INTEGER || id->value().IsNull()) return false;
        if (id->value().GetValue<int32_t>() != 0) continue;
        ++regular_rows;
        for (size_t i = groups; i + 1 < keys; ++i) {
            const auto nil = access.cast<const c::Literal>(row[slots[i]]);
            if (!nil || !nil->value().IsNull() ||
                !nil->data_type().EqualsIncludingCollation(lower.grouping_expressions[i]->data_type())) return false;
        }
    }
    if (regular_rows != 1) return false;
    bool first = false;
    for (const auto &call : request.aggregate_expressions) {
        if (!call || call->is_distinct()) return false;
        const auto function = access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
        if (!function) return false;
        if (!function->order_dependent()) continue;
        first = true;
        if (native_first_ignore_nulls(connection,*function) != std::optional<bool>(true) ||
            !call->filter() || function->children().size() != 1) return false;
        // Foldable propagation may replace a regular aggregate output with
        // a literal. Uniqueness concerns the protected grouping/gid values;
        // the selected payload need not itself be an AttributeReference.
        for (const auto &argument : function->children()[0]->references().to_seq()) {
            const auto ordinal = input.index_of(argument->expr_id());
            if (ordinal < 0 || !same_key_reference(*argument,*input[size_t(ordinal)])) return false;
        }
        const auto equal = access.cast<const c::EqualTo>(*call->filter());
        if (!equal || !equal->binding_matches_input()) return false;
        const auto zero = [&](const c::Expression::Ptr &expression) {
            const auto literal = access.cast<const c::Literal>(expression);
            return literal && literal->data_type() == d::LogicalType::INTEGER &&
                !literal->value().IsNull() && literal->value().GetValue<int32_t>() == 0;
        };
        if (!((equal->left()->semantic_equals(*gid) && zero(equal->right())) ||
              (equal->right()->semantic_equals(*gid) && zero(equal->left())))) return false;
    }
    return first;
}
void validate_local_final_domain(const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent,
        const e::PlanningBorrow<const NativeAggregatePlanningRDD> &partial,
        NativeCountDistinctRole, const std::vector<e::PlanningBorrow<const c::NamedExpression>> &groups) {
    auto access = e::CurrentAccess::get();
    auto actual = parent;
    while (actual != partial) {
        const auto sorted = access.cast<const NativeNarrowPlanningRDD>(actual);
        require(sorted && access.cast<const e::SortExec>(sorted->region()) &&
            same_attributes(sorted->region()->output(),sorted->parent()->region()->output()) &&
            *sorted->region()->output_partitioning() == *sorted->parent()->region()->output_partitioning(),
            "local Final lost its ordering-only Partial lineage");
        actual = sorted->parent();
    }
    const auto current = parent->partitions(), produced = partial->partitions();
    require(current->size() == produced->size() && !produced->empty(),
        "local Final changed its actual Partial partition domain");
    if (parent->get_num_partitions() != 1) {
        require(!groups.empty() && bool(aggregate_group_hash(*partial,c::Expression::Children(groups.begin(),groups.end()))),
            "local grouped Final requires a real co-located Hash grouping domain");
    }
    for (size_t i = 0; i < current->size(); ++i)
        require(current->at(i) == produced->at(i) && current->at(i)->index() == int32_t(i),
            "local Final changed its actual Partial partition mapping");
}

// Trace only after binding has verified the actual grouping occurrence. Follow
// attribute projections, never filters, limits, computed keys or cached input.
struct PartialTaskTrace {
    static constexpr size_t limit = 16;
    std::optional<partial_group_detail::PlainLayout> layout;
    std::vector<std::pair<uint32_t, partial_group_detail::Rows>> tasks;
};

void describe_state_bytes(LogRecord &record, const partial_group_detail::PlainLayout &layout,
                          uint64_t upper, std::optional<uint64_t> point) {
    if (const auto bytes = layout.state_values(upper)) record.field("state_plain_bytes_at_row_cap", *bytes);
    else record.field("state_cap_reason", "overflow");
    if (point) {
        if (const auto bytes = layout.state_values(*point)) record.field("state_plain_bytes_at_point", *bytes);
        else record.field("state_point_reason", "overflow");
    }
}

void describe_partial_groups(e::PlanningOwnerAccess &access, NativeBatchPlanningRDD::Ptr parent,
                             uint32_t ordinal, LogRecord &record, PartialTaskTrace *exchange = nullptr,
                             uint32_t buckets = 0) {
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(parent)) {
        const auto project = ::lemo::native_project_view(narrow->region());
        if (!project || ordinal >= project->project_list().size()) {
            record.field("reason", "non-project");
            return;
        }
        c::Expression::Ptr expression = project->project_list().at(ordinal);
        while (const auto alias = access.cast<const c::Alias>(expression)) expression = alias->child();
        const auto attr = access.cast<const c::AttributeReference>(expression);
        parent = narrow->parent();
        const auto input = parent->region()->output();
        const auto index = attr ? c::AttributeSeq(input).index_of(attr->expr_id()) : -1;
        if (index < 0 || !same_key_reference(*attr, *input[size_t(index)])) {
            record.field("reason", "computed-key");
            return;
        }
        ordinal = uint32_t(index);
    }
    const auto scan = access.cast<const NativeDataSourcePlanningRDD>(parent);
    if (!scan || scan->cache_generation() || ordinal >= scan->output_to_source_column().size()) {
        record.field("reason", "not-fixed-scan");
        return;
    }
    const auto &key = scan->input()->definition().schema.at(scan->output_to_source_column()[ordinal]);
    const auto input = scan->input();
    const auto parts = scan->source_partitions();
    record.field("column_id", uint64_t(key.id)).field("scan_tasks", uint64_t(parts.size()));
    uint64_t upper = 0, point = 0, exact = 0, estimated = 0, blocks = 0;
    const char *reason = "empty";
    const char *missing = nullptr;
    for (const auto &part : parts) {
        const auto rows = partial_group_detail::task_rows(input->definition(), input->ranges(), part->partition(), key);
        if (exchange && exchange->tasks.size() < PartialTaskTrace::limit)
            exchange->tasks.emplace_back(part->partition().id, rows);
        if (!missing && (!rows.upper || *rows.upper > UINT64_MAX - upper))
            missing = rows.upper ? "overflow" : rows.reason;
        if (missing) {
            // Retain independent task evidence even when the total is unknown.
            if (!exchange || exchange->tasks.size() == PartialTaskTrace::limit) break;
            continue;
        }
        upper += *rows.upper;
        // No empty Parquet files. This sum is bounded by the checked row total.
        blocks += std::min<uint64_t>(buckets, *rows.upper);
        if (rows.point) {
            point += *rows.point;
            if (rows.exact) ++exact;
            else ++estimated;
        } else {
            reason = rows.reason;
        }
    }
    if (exchange) record.field("task_details", uint64_t(exchange->tasks.size()));
    if (missing) {
        record.field("reason", missing);
        return;
    }
    record.field("upper_rows", upper).field("exact_tasks", exact).field("estimated_tasks", estimated);
    if (exchange) {
        record.field("buckets", uint64_t(buckets)).field("nonempty_blocks_upper", blocks);
        const auto &layout = exchange->layout;
        if (!layout) {
            record.field("layout_reason", "unsupported-carrier");
        } else {
            record.field("key_plain_width", layout->key).field("state_plain_width", layout->states);
            describe_state_bytes(record, *layout, upper,
                                 exact + estimated == parts.size() ? std::optional<uint64_t>(point) : std::nullopt);
            if (const auto bytes = layout->values(upper))
                record.field("plain_bytes_at_row_cap", *bytes);
            else record.field("layout_reason", "overflow");
            if (exact + estimated == parts.size()) {
                if (const auto bytes = layout->values(point)) record.field("plain_bytes_at_point", *bytes);
            }
        }
    }
    if (exact == parts.size()) record.field("exact_rows", point).field("reason", "exact");
    else if (exact + estimated == parts.size()) record.field("estimated_rows", point).field("reason", "ndv");
    else record.field("reason", reason);
}

}
NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::aggregate::HashAggregateExec> node,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, NativeRDDOutputLayout::Ptr input_layout) {
    return prepare_actual(access, connection, native_rdd_compile_detail::copy_unary_region(node, *parent), false, parent, input_layout);
}
NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::aggregate::SortAggregateExec> node,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, NativeRDDOutputLayout::Ptr input_layout) {
    return prepare_actual(access, connection, native_rdd_compile_detail::copy_unary_region(node, *parent), true, parent, input_layout);
}
void native_rdd_compile_detail::trace_partial_shuffle(e::PlanningOwnerAccess &access,
        NativeBatchPlanningRDD::Ptr input, uint32_t ordinal, const StorageSchema &schema, uint32_t buckets, int32_t shuffle_id) {
    log_planning_decision("planning", "partial_shuffle_bytes", [&](LogRecord &record) {
        record.field("shuffle_id", int64_t(shuffle_id));
        const auto begin = std::chrono::steady_clock::now();
        PartialTaskTrace detail;
        detail.layout = partial_group_detail::plain_layout(schema);
        describe_partial_groups(access, input, ordinal, record, &detail, buckets);
        record.field("estimate_ns", uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now() - begin).count()));
        for (const auto &[id, rows] : detail.tasks) {
            log_planning_decision("planning", "partial_task_estimate", [&](LogRecord &task) {
                task.field("shuffle_id", int64_t(shuffle_id)).field("scan_partition", uint64_t(id))
                    .field("reason", rows.reason);
                if (!rows.upper) return;
                task.field("upper_rows", *rows.upper);
                if (rows.point) task.field(rows.exact ? "exact_rows" : "estimated_rows", *rows.point);
                if (detail.layout) describe_state_bytes(task, *detail.layout, *rows.upper, rows.point);
                else task.field("layout_reason", "unsupported-carrier");
            });
        }
    });
}

NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare_actual(e::PlanningOwnerAccess &access,
        d::Connection &connection, e::SparkPlan::Ptr actual, bool is_sort,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, NativeRDDOutputLayout::Ptr input_layout) {
    auto input_ordering = actual->required_child_ordering().at(0);
    auto output_ordering = actual->output_ordering();
    auto request = aggregate_request(*actual);
    auto input = parent->region()->output();
    require(bool(input_layout), "native aggregate requires its prepared input layout");
    input_layout->validate_owner(*parent);
    StorageSchema schema = input_layout->storage_schema();
    auto phase = c::AggregateMode::Partial;
    std::vector<uint32_t> groups, inputs, outputs;
    e::SparkPlan::Attributes function_input_buffers, producer_buffers;
    std::vector<NativeAggregateStateBinding::Ptr> states;
    e::PlanningBorrow<const NativeAggregatePlanningRDD> local_partial;
    const auto &node = *actual;
    require(!request.is_streaming, "native aggregate RDD requires batch input");
    const bool keys_only = request.aggregate_expressions.empty();
    const bool has_distinct = std::any_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),
        [](const auto &call){return call && call->is_distinct();});
    const bool mixed = has_distinct &&
        std::any_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) {
            return call && call->mode() == c::AggregateMode::PartialMerge;
        }) && std::any_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) {
            return call && call->is_distinct() && call->mode() == c::AggregateMode::Partial;
        });
    NativeCountDistinctRole distinct_role = NativeCountDistinctRole::None;
    bool multi_distinct_upper = false;
    bool key_only_complete=false;
    e::PlanningBorrow<const NativeAggregatePlanningRDD> distinct_producer;
    bool key_results = request.result_expressions.size() == request.grouping_expressions.size();
    for (size_t i = 0; key_results && i < request.grouping_expressions.size(); ++i) {
        const auto column = access.cast<const c::AttributeReference>(request.result_expressions[i]);
        key_results = column && column->fast_equals(*request.grouping_expressions[i]->to_attribute());
    }
    if (keys_only) {
        const auto width = request.grouping_expressions.size();
        require(width <= size_t(std::numeric_limits<int32_t>::max()) && request.aggregate_attributes.empty(),
            "native grouping-only phase has an invalid key/aggregate layout");
        if (is_sort) require(width > 0 && key_results,
            "native Sort grouping-only phase requires its complete canonical key tuple");
        if (!request.required_child_distribution_expressions) {
            require(request.initial_input_buffer_offset == 0 && key_results,
                "native grouping Partial must preserve its complete key tuple");
            if (width) distinct_role = NativeCountDistinctRole::LocalKeys;
        } else {
            require(request.initial_input_buffer_offset == int32_t(width) && request.required_child_distribution_expressions->size() == width,
                "native grouping Final distribution width differs");
            for (size_t i = 0; i < width; ++i)
                require(request.required_child_distribution_expressions->at(i)->semantic_equals(*request.grouping_expressions[i]),
                    "native grouping Final changed its complete distribution tuple");
            const auto ordered_input=ordering_only_input(parent);
            const auto shuffled=access.cast<const NativeShuffledPlanningRDD>(ordered_input);
            const auto candidate=access.cast<const NativeAggregatePlanningRDD>(shuffled?shuffled->parent():ordered_input);
            const bool local_keys=candidate && candidate->phase_binding()->distinct_role()==NativeCountDistinctRole::LocalKeys;
            if (is_sort && !local_keys) {
                // ReplaceHashWithSortAgg may combine a linked empty-function
                // Partial/Final pair. There is no expression carrying Complete;
                // retain that scope only with the actual complete input-domain
                // validation below, never by inventing an aggregate or producer.
                key_only_complete=true;
            } else if (width && key_results) {
                distinct_role = NativeCountDistinctRole::GlobalKeys;
                distinct_producer = global_distinct_keys_producer(parent,true);
                const auto produced = distinct_producer->region()->output();
                require(produced.size() == width, "DISTINCT global keys dropped part of the local key tuple");
                for (size_t i = 0; i < width; ++i)
                    require(request.grouping_expressions[i]->to_attribute()->fast_equals(*produced[i]),
                        "DISTINCT global keys changed the local key tuple order/identity");
            }
        }
    } else require(bool(request.aggregate_expressions.front()), "null native aggregate phase");
    require(request.child->fast_equals(*parent->region()) && same_attributes(request.child->output(),input),
        "native aggregate RDD parent differs from actual physical child");
    require(e::exchange::ValidateRequirements::validate_node(node),"native aggregate RDD has unmet physical requirements");
    // The mixed phase emits Partial states while each request expression keeps
    // its real PartialMerge or Partial mode for the native compiler.
    phase = keys_only ? (key_only_complete ? c::AggregateMode::Complete : request.required_child_distribution_expressions ?
        (distinct_role == NativeCountDistinctRole::GlobalKeys ? c::AggregateMode::PartialMerge : c::AggregateMode::Final) :
        c::AggregateMode::Partial) :
        mixed ? c::AggregateMode::Partial : request.aggregate_expressions.front()->mode();
    require(keys_only || phase==c::AggregateMode::Partial || phase==c::AggregateMode::Final ||
        phase==c::AggregateMode::PartialMerge ||
        phase==c::AggregateMode::Complete,
        "native aggregate RDD requires a qualified batch phase");
    const bool expanded_input = native_expand_in_local_lineage(*parent);
    if (expanded_input && !keys_only) {
        require(phase == c::AggregateMode::Partial,
            "Expand aggregation requires its native Partial phase");
        for (const auto &expression : request.aggregate_expressions)
            require(expression && expression->mode() == c::AggregateMode::Partial && !expression->is_distinct(),
                "Expand Partial retains an unlowered DISTINCT instruction");
    }
    if (is_sort) {
        // Spark orders the entire grouping tuple. Native grouping, state
        // offsets and output restoration below bind every actual occurrence;
        // tuple width does not select a different local aggregation mechanism.
        // Empty recipe inputs retain zero map Tasks. A Partial has no local
        // execution in that domain; Final/Complete still require a real input
        // partition, supplied by the original prepared Shuffle where needed.
        // An empty grouping tuple uses the same native global aggregate and
        // has neither a required input order nor a public output Sort.
        require(parent->get_num_partitions()>=0 &&
            (phase==c::AggregateMode::Partial || parent->get_num_partitions()>0),
            "native SortAggregate requires a qualified actual partition domain");
        require(c::SortOrder::ordering_satisfies(request.child->output_ordering(),input_ordering),
            "native SortAggregate input ordering is not satisfied");
    }
    c::AttributeSeq attributes(input);
    for(const auto &group:request.grouping_expressions) {
        const auto key=access.cast<const c::AttributeReference>(group);
        require(key && key->deterministic(),"native aggregate RDD grouping requires actual scalar AttributeReference occurrences");
        const auto ordinal=attributes.index_of(key->expr_id());
        require(ordinal>=0 && same_key_reference(*key,*input[size_t(ordinal)]),
            "native aggregate grouping differs from actual input occurrence");
        const auto type=key->data_type();const auto annotations=key->type_annotations();
        require(native_join_hash_type(type,true) && !type.HasAlias() &&
            (!annotations || (annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null())),
            "native aggregate grouping is outside the qualified scalar domain");
        auto prepared=prepare_native_grouping_key(connection,d::make_uniq<d::BoundReferenceExpression>(type,0));
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(prepared.key.get());
        require(native_prepared_group_key(connection,group,request.child) ||
            (!prepared.requires_representative && reference && reference->Index()==0 &&
             reference->GetReturnType().EqualsIncludingCollation(type)),
            "native aggregate grouping requires unchanged or authenticated prepared scalar identity");
        groups.push_back(uint32_t(ordinal));
    }
    const auto no_representative=std::numeric_limits<uint32_t>::max();
    std::vector<uint32_t> representatives(request.aggregate_expressions.size(),no_representative);
    for (size_t i=0;i<request.aggregate_expressions.size();++i) {
        const auto call=request.aggregate_expressions[i];
        if (!call || native_first_ignore_nulls(connection,*call->aggregate_function())!=std::optional<bool>(false) ||
            call->is_distinct() || call->filter()) continue;
        if (call->mode()==c::AggregateMode::Partial) {
            if (const auto key=native_grouping_representative_key(connection,request,i)) representatives[i]=*key;
            continue;
        }
        e::PlanningBorrow<const NativeAggregatePlanningRDD> source;
        if (call->mode()==c::AggregateMode::PartialMerge) {
            source=mixed ? access.cast<const NativeAggregatePlanningRDD>(ordering_only_input(parent)) : global_distinct_keys_producer(parent,true);
        } else if (call->mode()==c::AggregateMode::Final) {
            const auto ordered=ordering_only_input(parent);
            const auto shuffle=access.cast<const NativeShuffledPlanningRDD>(ordered);
            source=access.cast<const NativeAggregatePlanningRDD>(shuffle ? shuffle->parent() : ordered);
        }
        if (!source || i>=source->phase_binding()->grouping_representatives().size()) continue;
        const auto source_key=source->phase_binding()->grouping_representatives()[i];
        const auto previous=source->phase_binding()->request();
        if (source_key==no_representative || source_key>=previous.grouping_expressions.size() ||
            i>=previous.aggregate_expressions.size() ||
            !call->aggregate_function()->fast_equals(*previous.aggregate_expressions[i]->aggregate_function())) continue;
        // A combine may drop DISTINCT keys, but must retain the particular
        // canonical grouping key on which this representative depends.
        for (size_t key=0;key<request.grouping_expressions.size();++key)
            if (same_key_reference(*request.grouping_expressions[key]->to_attribute(),*source->region()->output()[source_key]))
                representatives[i]=uint32_t(key);
    }
    bool combinable_or_representative=true;
    for (size_t i=0;i<request.aggregate_expressions.size();++i) {
        const auto call=request.aggregate_expressions[i];
        const auto function=call ? access.cast<const c::NativeAggregateFunction>(call->aggregate_function()) :
            e::PlanningBorrow<const c::NativeAggregateFunction>{};
        combinable_or_representative &= function && (!function->order_dependent() || representatives[i]!=no_representative || native_boolean_first(connection,*function) ||
            native_source_combinable_aggregate(connection,*function));
    }
    // ReplaceHashWithSortAgg can replace only Partial while Final stays Hash
    // above the Shuffle. Both local algorithms publish the same complete
    // grouping prefix and authenticated states; the consumer must recognize
    // the actual Sort Partial producer as well. Complete and Sort Final do not
    // acquire the key-merge role merely from their local algorithm.
    const bool regular_keys = (!is_sort || phase==c::AggregateMode::Partial || phase==c::AggregateMode::PartialMerge) && !keys_only &&
        !groups.empty() && !has_distinct && combinable_or_representative;
    if (regular_keys && phase == c::AggregateMode::Partial) {
        distinct_role = NativeCountDistinctRole::LocalKeys;
    } else if (regular_keys && (phase == c::AggregateMode::PartialMerge || phase == c::AggregateMode::Final)) {
        const auto producer = global_distinct_keys_producer(parent,true);
        require(producer->phase_binding()->group_input_ordinals().size() == groups.size() &&
            producer->phase_binding()->states().size() == request.aggregate_expressions.size(),
            "native grouped merge lost its complete key/state producer");
        for (size_t i = 0; i < groups.size(); ++i)
            require(request.grouping_expressions[i]->semantic_equals(*producer->region()->output()[i]),
                "native grouped merge changed its complete grouping tuple");
        distinct_role = NativeCountDistinctRole::GlobalKeys;
        distinct_producer = producer;
    }
    require(phase != c::AggregateMode::PartialMerge || keys_only || distinct_role == NativeCountDistinctRole::GlobalKeys,
        "native state PartialMerge requires its actual complete key producer");
    const bool mixed_two_distinct = native_mixed_multi_count_distinct_phase(connection,request);
    const bool rewritten_first = (phase == c::AggregateMode::Partial || phase == c::AggregateMode::Complete) &&
        rewritten_first_input(connection,request,parent);
    if (rewritten_first) multi_distinct_upper = true;
    if (phase == c::AggregateMode::Partial) {
        const auto producer = access.cast<const NativeAggregatePlanningRDD>(ordering_only_input(parent));
        const bool pure_multi = producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            producer->phase_binding()->states().empty() && input.size() == request.grouping_expressions.size() + request.aggregate_expressions.size() + 1 &&
            native_multi_count_distinct_filters(request.aggregate_expressions,input);
        if (mixed_two_distinct || pure_multi) {
            require(producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys,
                "multi-DISTINCT counters require their actual global key producer");
            for (size_t i = 0; i < request.grouping_expressions.size(); ++i)
                require(request.grouping_expressions[i]->fast_equals(*input[i]), "multi-DISTINCT counters changed their grouping tuple");
            validate_distinct_producer(NativeCountDistinctRole::GlobalKeys,producer->parent(),producer->phase_binding()->distinct_producer(),true);
            multi_distinct_upper = true;
        }
    }
    const auto output=node.output();
    for(size_t i=0;i<request.aggregate_expressions.size();++i) {
        const auto &expression=request.aggregate_expressions[i];
        require(expression && (expression->mode()==phase || (mixed && !expression->is_distinct() && expression->mode()==c::AggregateMode::PartialMerge)),
            "native aggregate RDD requires certified phase functions");
        if (expression->is_distinct()) {
            require(!expression->filter(), "physical DISTINCT retains an unlowered FILTER");
            require(phase==c::AggregateMode::Partial || phase==c::AggregateMode::Final ||
                (is_sort && phase==c::AggregateMode::Complete), "physical DISTINCT has an unprepared phase");
            if (phase == c::AggregateMode::Partial || phase == c::AggregateMode::Complete) {
                distinct_role = NativeCountDistinctRole::PartialCount;
                distinct_producer = access.cast<const NativeAggregatePlanningRDD>(ordering_only_input(parent));
                validate_distinct_producer(distinct_role,parent,distinct_producer);
                const auto key_width = distinct_producer->phase_binding()->group_input_ordinals().size();
                const auto ordinary_states = distinct_producer->phase_binding()->states().size();
                const bool partial_layout=phase==c::AggregateMode::Partial && !request.required_child_distribution_expressions &&
                    request.initial_input_buffer_offset==int32_t(key_width);
                const bool complete_layout=phase==c::AggregateMode::Complete && request.required_child_distribution_expressions &&
                    request.initial_input_buffer_offset==int32_t(groups.size()) && !ordinary_states &&
                    std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),
                        [](const auto &call){return call && call->is_distinct();});
                require(key_width >= groups.size() && (partial_layout || complete_layout) && input.size() == key_width + ordinary_states,
                    "DISTINCT updates require their complete deduplicated tuple/state layout");
                for (size_t group = 0; group < groups.size(); ++group)
                    require(groups[group] == group && same_key_reference(*request.grouping_expressions[group]->to_attribute(),*input[group]),
                        "DISTINCT Partial changed its business grouping prefix");
                const auto args = expression->aggregate_function()->children();
                for (const auto &argument : args) if (!argument->foldable()) {
                    bool found = false;
                    for (size_t key = groups.size(); key < key_width; ++key)
                        found |= argument->semantic_equals(*input[key]);
                    require(found, "DISTINCT argument escapes its deduplicated tuple");
                }
                for (size_t key = groups.size(); key < key_width; ++key) {
                    bool found = false;
                    for (const auto &argument : args)
                        found |= !argument->foldable() && argument->semantic_equals(*input[key]);
                    require(found, "DISTINCT functions do not share the same complete argument set");
                }
            } else distinct_role = NativeCountDistinctRole::FinalCount;
        }
        const auto function=access.cast<const c::NativeAggregateFunction>(expression->aggregate_function());
        require(function && (!function->order_dependent() || native_boolean_first(connection,*function) || native_source_combinable_aggregate(connection,*function) || mixed_two_distinct || rewritten_first ||
            representatives[i]!=no_representative ||
            (phase == c::AggregateMode::Final && native_first_ignore_nulls(connection,*function).has_value())),"native aggregate RDD requires frozen functions with certified native state merges");
        const auto buffers=function->agg_buffer_attributes(), incoming=function->input_agg_buffer_attributes();
        require(buffers.size()==1 && incoming.size()==1,"native aggregate RDD requires one native state per function");
        auto state=qualify_native_aggregate_state(connection,*function);
        require(state && buffers[0]->data_type().EqualsIncludingCollation(state->state_type()) &&
            incoming[0]->data_type().EqualsIncludingCollation(state->state_type()),"native aggregate function buffer state identity differs");
        states.push_back(std::move(state));function_input_buffers.push_back(incoming[0]);
        if(phase==c::AggregateMode::Partial || phase==c::AggregateMode::PartialMerge) {
            const auto position=groups.size()+i;
            const auto result_column = position < request.result_expressions.size() ?
                access.cast<const c::AttributeReference>(request.result_expressions[position]) : e::PlanningBorrow<const c::AttributeReference>{};
            require(result_column && result_column->fast_equals(*incoming[0]) && position<output.size() && output[position]->expr_id()==incoming[0]->expr_id() &&
                output[position]->fast_equals(*incoming[0]),"native Partial output does not preserve its exact input buffer occurrence");
            outputs.push_back(uint32_t(position));producer_buffers.push_back(output[position]);
            if (expression->mode() == c::AggregateMode::PartialMerge) {
                const auto source = mixed ? access.cast<const NativeAggregatePlanningRDD>(ordering_only_input(parent)) : distinct_producer;
                const auto slot = size_t(request.initial_input_buffer_offset) + i;
                require(!expression->filter() && source && source->phase_binding()->states().size() == (mixed ? size_t(std::count_if(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[](const auto &call) { return call->mode() == c::AggregateMode::PartialMerge; })) : request.aggregate_expressions.size()) &&
                    states.back()->equals(*source->phase_binding()->states()[i]) && slot < input.size() &&
                    input[slot]->fast_equals(*incoming[0]) && input[slot]->fast_equals(*source->region()->output()[source->phase_binding()->buffer_output_ordinals().at(i)]) &&
                    input[slot]->data_type().EqualsIncludingCollation(states.back()->state_type()),
                    "COUNT PartialMerge input is not the actual complete producer state");
                inputs.push_back(uint32_t(slot));
            }
        } else if (phase==c::AggregateMode::Final) {
            require(!expression->filter(),"native Final aggregate cannot retain input FILTER");
            const auto position=size_t(request.initial_input_buffer_offset)+i;
            require(position<input.size() && input[position]->data_type().EqualsIncludingCollation(states.back()->state_type()),
                "native Final input buffer offset or state identity differs");
            if (has_distinct || native_count_role(*function) != NativeCountRole::None)
                require(input[position]->fast_equals(*incoming[0]),
                    "DISTINCT Final input does not belong to the current function buffer occurrence");
            inputs.push_back(uint32_t(position));producer_buffers.push_back(input[position]);
        }
    }
    if (phase == c::AggregateMode::PartialMerge && !keys_only) {
        require(output.size() == groups.size() + states.size() && outputs.size() == states.size() && inputs.size() == states.size(),
            "mixed key merge changed its exact state layout");
        for (size_t i = 0; i < groups.size(); ++i)
            require(output[i]->fast_equals(*request.grouping_expressions[i]->to_attribute()),
                "mixed key merge changed its output key identity");
    }
    if(phase==c::AggregateMode::Partial) {
        require(!request.required_child_distribution_expressions &&
            request.initial_input_buffer_offset==(distinct_role == NativeCountDistinctRole::PartialCount ? int32_t(distinct_producer->phase_binding()->group_input_ordinals().size()) : 0) &&
            output.size()==groups.size()+states.size(),"native Partial requires original AggUtils state layout");
        for(size_t i=0;i<groups.size();++i) {
            const auto column = access.cast<const c::AttributeReference>(request.result_expressions[i]);
            require(column && column->fast_equals(*request.grouping_expressions[i]->to_attribute()) &&
                output[i]->fast_equals(*column), "native Partial output grouping occurrence differs");
        }
    } else if (phase==c::AggregateMode::Final) {
        const auto shuffle_parent=ordering_only_input(parent);
        const auto shuffle=access.cast<const NativeShuffledPlanningRDD>(shuffle_parent);
        const auto partial=shuffle ? access.cast<const NativeAggregatePlanningRDD>(shuffle->parent()) :
            access.cast<const NativeAggregatePlanningRDD>(shuffle_parent);
        require(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial,
            "native Final requires its actual Partial producer");
        multi_distinct_upper = partial->phase_binding()->multi_distinct_count_upper();
        for (size_t i=0;i<request.aggregate_expressions.size();++i) {
            const auto &call=request.aggregate_expressions[i];
            const auto function=access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
            require(function && (!function->order_dependent() || native_boolean_first(connection,*function) || native_source_combinable_aggregate(connection,*function) || multi_distinct_upper || representatives[i]!=no_representative),
                "native Final lost its certified merge or actual singleton/grouping-representative Partial proof");
        }
        if (!shuffle) {
            validate_local_final_domain(parent, partial, distinct_role, request.grouping_expressions);
            local_partial=partial;
        }
        if (distinct_role == NativeCountDistinctRole::FinalCount) {
            distinct_producer = partial;
            validate_distinct_producer(distinct_role, parent, distinct_producer);
        }
        const auto &producer=*partial->phase_binding();
        require(request.initial_input_buffer_offset==int32_t(groups.size()) &&
            input.size()==groups.size()+states.size() && producer.states().size()==states.size() &&
            producer.group_input_ordinals().size()==groups.size(),"native Final differs from complete Partial state layout");
        for(size_t i=0;i<groups.size();++i)
            require(input[groups[i]]->expr_id()==partial->region()->output()[i]->expr_id() &&
                request.grouping_expressions[i]->to_attribute()->expr_id()==input[groups[i]]->expr_id(),
                "native Final grouping identity/order differs from Partial producer");
        for(size_t i=0;i<states.size();++i) {
            const auto position=producer.buffer_output_ordinals().at(i);
            require(position==inputs[i] && producer.states()[i]->equals(*states[i]) &&
                producer_buffers[i]->fast_equals(*partial->region()->output()[position]),
                "native Final buffer occurrence differs from actual Partial state producer");
        }
        if (shuffle) {
            shuffle->handle()->validate(shuffle->dependency());
            if(groups.empty() || (is_sort && access.cast<const c::SinglePartition>(shuffle->routing_partitioning()))) {
                require(access.cast<const c::SinglePartition>(shuffle->routing_partitioning()) &&
                    shuffle->get_num_partitions()==1 && !shuffle->hash_binding(),"native global Final requires actual Single Shuffle domain");
            } else {
                const auto hash=access.cast<const c::HashPartitioning>(shuffle->routing_partitioning());
                require(hash && shuffle->hash_binding(),"native grouped Final requires its actual qualified Hash reader");
                shuffle->hash_binding()->validate(*hash,partial->region()->output(),shuffle->input_schema());
                for(size_t i=0;i<shuffle->hash_binding()->input_ordinals().size();++i)
                    require(std::any_of(groups.begin(),groups.end(),[&](auto slot) {
                        const auto key=access.cast<const c::AttributeReference>(input[slot]);
                        return key && shuffle->hash_binding()->matches_key(i,*key);
                    }),"native Final Hash route is outside its complete grouping tuple");
            }
        }
    }
    if (phase==c::AggregateMode::Complete) {
        require(request.initial_input_buffer_offset>=0 &&
            request.required_child_distribution_expressions.has_value(),
            "native Complete requires the actual source Complete request");
        const auto partitioning=parent->region()->output_partitioning();
        if (groups.empty()) {
            // Single-bucket Hash/Range input also contains the whole relation.
            // Require the actual global request and one complete partition;
            // never treat a one-group-per-bucket domain as a global aggregate.
            require(request.required_child_distribution_expressions->empty() &&
                parent->get_num_partitions()==1 && partitioning->num_partitions()==1,
                "native global Complete requires its original AllTuples request and one actual partition");
        } else if (access.cast<const c::SinglePartition>(partitioning))
            require(parent->get_num_partitions()==1,"native Complete Single metadata differs from actual partition domain");
        else {
            const c::Expression::Children keys(request.grouping_expressions.begin(),request.grouping_expressions.end());
            require(parent->get_num_partitions()==1 || bool(aggregate_group_hash(*parent,keys)),
                "native Complete requires actual complete Single or co-located Hash grouping domain");
        }
    }
    revalidate_prepared(connection, node, actual, states, function_input_buffers);
    if (regular_keys && phase == c::AggregateMode::Partial && groups.size() == 1 && !multi_distinct_upper) {
        log_planning_decision("planning", "partial_group_rows", [&](LogRecord &record) {
            const auto begin = std::chrono::steady_clock::now();
            describe_partial_groups(access, parent, groups.front(), record);
            record.field("estimate_ns", uint64_t(std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - begin).count()));
        });
    }
    auto stored_request = store_request(access, request);
    auto stored_input = c::FieldCodec<e::SparkPlan::Attributes>::store(access, input);
    auto stored_input_order = c::FieldCodec<c::SortOrder::Ordering>::store(access, input_ordering);
    auto stored_output_order = c::FieldCodec<c::SortOrder::Ordering>::store(access, output_ordering);
    auto stored_functions = c::FieldCodec<e::SparkPlan::Attributes>::store(access, function_input_buffers);
    auto stored_producers = c::FieldCodec<e::SparkPlan::Attributes>::store(access, producer_buffers);
    auto stored_states = c::FieldCodec<std::vector<NativeAggregateStateBinding::Ptr>>::store(access, states);
    return {{access.member(actual), is_sort, std::move(stored_input_order), std::move(stored_output_order),
        std::move(stored_request), std::move(stored_input), c::qualify_native(std::move(schema)), access.member(input_layout), phase,
        std::move(groups), std::move(inputs), std::move(outputs), std::move(stored_functions), std::move(stored_producers),
        std::move(stored_states), access.member(local_partial), distinct_role, access.member(distinct_producer), multi_distinct_upper, std::move(representatives)}};
}
NativeAggregatePhaseBinding::StoredRequest NativeAggregatePhaseBinding::store_request(e::PlanningOwnerAccess &access, const Request &value) {
    return {c::FieldCodec<std::optional<e::SparkPlan::Expressions>>::store(access, value.required_child_distribution_expressions),
        value.is_streaming, value.num_shuffle_partitions,
        c::FieldCodec<decltype(value.grouping_expressions)>::store(access, value.grouping_expressions),
        c::FieldCodec<decltype(value.aggregate_expressions)>::store(access, value.aggregate_expressions),
        c::FieldCodec<e::SparkPlan::Attributes>::store(access, value.aggregate_attributes), value.initial_input_buffer_offset,
        c::FieldCodec<decltype(value.result_expressions)>::store(access, value.result_expressions), access.member(value.child)};
}
NativeAggregatePhaseBinding::Request NativeAggregatePhaseBinding::read_request(e::PlanningOwnerAccess &access, const StoredRequest &stored) {
    auto local = c::FieldRead<StoredRequest>::read(access, stored);
    return {std::move(std::get<0>(local)), std::get<1>(local), std::get<2>(local), std::move(std::get<3>(local)),
        std::move(std::get<4>(local)), std::move(std::get<5>(local)), std::get<6>(local),
        std::move(std::get<7>(local)), std::move(std::get<8>(local))};
}
NativeAggregatePhaseBinding::NativeAggregatePhaseBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::SparkPlan::Ptr NativeAggregatePhaseBinding::actual_plan() const { return e::CurrentAccess::get().local(std::get<0>(fields_.get<0>())); }
NativeAggregatePhaseBinding::Request NativeAggregatePhaseBinding::request() const {
    auto access = e::CurrentAccess::get(); return read_request(access, std::get<4>(fields_.get<0>()));
}
NativeRDDOutputLayout::Ptr NativeAggregatePhaseBinding::input_layout() const { return e::CurrentAccess::get().local(std::get<7>(fields_.get<0>())); }
std::vector<NativeAggregateStateBinding::Ptr> NativeAggregatePhaseBinding::states() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredStates>::read(access, std::get<14>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeAggregatePhaseBinding::required_input_ordering() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeAggregatePhaseBinding::output_ordering() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<3>(fields_.get<0>()));
}
e::SparkPlan::Attributes NativeAggregatePhaseBinding::input() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<5>(fields_.get<0>()));
}
e::SparkPlan::Attributes NativeAggregatePhaseBinding::function_input_buffers() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<12>(fields_.get<0>()));
}
e::PlanningBorrow<const NativeAggregatePlanningRDD> NativeAggregatePhaseBinding::local_partial_producer() const {
    return e::CurrentAccess::get().local(std::get<15>(fields_.get<0>()));
}
e::PlanningBorrow<const NativeAggregatePlanningRDD> NativeAggregatePhaseBinding::distinct_producer() const {
    return e::CurrentAccess::get().local(std::get<17>(fields_.get<0>()));
}
e::PlanningBorrow<const c::HashPartitioning> NativeAggregatePhaseBinding::group_hash_partitioning() const {
    const auto parent=input_layout()->owner();
    if(parent->get_num_partitions()<=1)return {};
    const auto groups=request().grouping_expressions;
    return aggregate_group_hash(*parent,c::Expression::Children(groups.begin(),groups.end()));
}
bool NativeAggregatePhaseBinding::inherits_group_hash() const {
    const bool keys_only=request().aggregate_expressions.empty();
    const bool group_merge=phase()==c::AggregateMode::PartialMerge && distinct_key_merge() && bool(distinct_producer());
    if((states().empty() && !keys_only) || group_input_ordinals().empty() ||
        (phase()!=c::AggregateMode::Partial && phase()!=c::AggregateMode::Complete && !group_merge &&
         !(phase()==c::AggregateMode::Final && local_partial_producer())))return false;
    return bool(group_hash_partitioning());
}
void NativeAggregatePhaseBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeAggregatePhaseBinding::validate(const e::aggregate::HashAggregateExec &node,
        const e::SparkPlan::Attributes &input, const StorageSchema &schema) const {
    require(!is_sort_aggregate(), "native Hash aggregate has a Sort phase certificate"); validate_actual(node, input, schema);
}
void NativeAggregatePhaseBinding::validate(const e::aggregate::SortAggregateExec &node,
        const e::SparkPlan::Attributes &input, const StorageSchema &schema) const {
    require(is_sort_aggregate(), "native Sort aggregate has a Hash phase certificate"); validate_actual(node, input, schema);
}
void NativeAggregatePhaseBinding::validate_actual(const e::SparkPlan &node,
        const e::SparkPlan::Attributes &current_input, const StorageSchema &schema) const {
    StartupTrace trace_timing("master", "native_region.aggregate_validate");
    auto access = e::CurrentAccess::get();
    require(node.fast_equals(*actual_plan()) && same_attributes(current_input, input()) && schema == std::get<6>(fields_.get<0>()).get(),
        "native aggregate phase differs from frozen actual request/input layout");
    auto layout = input_layout();
    require(layout && same_attributes(layout->business_attributes(), current_input), "native aggregate input has no actual business/storage layout");
    layout->validate(*layout->owner(), schema);
    require(e::exchange::ValidateRequirements::validate_node(node), "native aggregate requirements changed after qualification");
    if (auto partial = local_partial_producer()) {
        validate_local_final_domain(layout->owner(), partial, distinct_role(), request().grouping_expressions);
    }
    validate_distinct_producer(distinct_role(), layout->owner(), distinct_producer(),
        (phase()==c::AggregateMode::Final && bool(local_partial_producer())) ||
        (phase()==c::AggregateMode::PartialMerge && distinct_key_merge()));
    if (is_sort_aggregate()) require(c::SortOrder::ordering_satisfies(node.children()[0]->output_ordering(), required_input_ordering()),
        "native SortAggregate input ordering changed after qualification");
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection, const e::aggregate::HashAggregateExec &node,
        const e::SparkPlan::Attributes &current_input, const StorageSchema &schema) const {
    require(!is_sort_aggregate(), "native Hash aggregate has a Sort phase certificate"); revalidate_actual(connection, node, current_input, schema);
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection, const e::aggregate::SortAggregateExec &node,
        const e::SparkPlan::Attributes &current_input, const StorageSchema &schema) const {
    require(is_sort_aggregate(), "native Sort aggregate has a Hash phase certificate"); revalidate_actual(connection, node, current_input, schema);
}
void NativeAggregatePhaseBinding::revalidate_actual(d::Connection &connection, const e::SparkPlan &node,
        const e::SparkPlan::Attributes &current_input, const StorageSchema &schema) const {
    validate_actual(node, current_input, schema);
    revalidate_prepared(connection, node, actual_plan(), states(), function_input_buffers());
}
void NativeAggregatePhaseBinding::revalidate_prepared(d::Connection &connection, const e::SparkPlan &node,
        e::SparkPlan::Ptr actual, const std::vector<NativeAggregateStateBinding::Ptr> &states,
        const e::SparkPlan::Attributes &function_input_buffers) {
    auto access = e::CurrentAccess::get();
    require(node.fast_equals(*actual), "native aggregate request changed after qualification");
    if (const auto hash = dynamic_cast<const e::aggregate::HashAggregateExec *>(&node))
        require(qualify_native_hash_aggregate(connection, aggregate_request(*hash)) == hash->native_support(),
            "native aggregate Hash support changed after qualification");
    const auto request = aggregate_request(*actual);
    require(request.aggregate_expressions.size() == states.size(), "native aggregate state width changed");
    for (size_t i = 0; i < states.size(); ++i) {
        const auto function = access.cast<const c::NativeAggregateFunction>(request.aggregate_expressions[i]->aggregate_function());
        require(bool(function), "native aggregate function changed after qualification");
        const auto incoming = function->input_agg_buffer_attributes();
        require(incoming.size() == 1 && incoming[0]->fast_equals(*function_input_buffers.at(i)),
            "native aggregate function input-buffer identity changed after qualification");
        states[i]->revalidate(connection, *function);
    }
}


namespace {
template <class Node>
e::PlanningBorrow<const c::HashPartitioning> window_hash_partitioning(
        const Node &node, const NativeBatchPlanningRDD &parent) {
    auto access=e::CurrentAccess::get();
    const auto partitioning=parent.region()->output_partitioning();
    std::function<e::PlanningBorrow<const c::HashPartitioning>(c::PartitioningPtr)> find;
    find=[&](c::PartitioningPtr value)->e::PlanningBorrow<const c::HashPartitioning> {
        if(const auto collection=access.cast<const c::PartitioningCollection>(value)) {
            for(const auto &child:collection->partitionings())if(const auto found=find(child))return found;
            return {};
        }
        const auto hash=access.cast<const c::HashPartitioning>(value);
        if(!hash || hash->num_partitions()!=parent.get_num_partitions() || hash->expressions().empty())return {};
        if(node.require_all_cluster_keys_for_distribution()) {
            if(hash->expressions().size()!=node.partition_spec().size())return {};
            for(size_t i=0;i<node.partition_spec().size();++i)
                if(!hash->expressions()[i]->semantic_equals(*node.partition_spec()[i]))return {};
        } else {
            const auto groups=node.partition_spec();
            for(const auto &route:hash->expressions())
                if(std::none_of(groups.begin(),groups.end(),
                    [&](const auto &group){return route->semantic_equals(*group);}))return {};
        }
        return hash;
    };
    return find(partitioning);
}
c::SortOrder::Ordering window_orders(d::Connection &connection,const e::window::WindowExec &node) {
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.child()->output()));
    const c::AttributeSeq input(node.child()->output());
    c::SortOrder::Ordering result;
    for(const auto &order:node.order_spec()) {
        const auto bound=compiler.bind_order(order);
        const auto key=c::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        const auto ordinal=key?input.index_of(key->expr_id()):-1;
        auto compiled=compiler.compile_order(*bound);
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(compiled.expression.get());
        require(key && ordinal>=0 && reference && reference->Index()==d::idx_t(ordinal) &&
            reference->GetReturnType().EqualsIncludingCollation(key->data_type()),
            "native Window ordering requires an unchanged actual native input slot");
        result.push_back(bound);
    }
    return result;
}
template <class Node>
NativeHashShuffleBinding::Ptr complete_window_parent_scope(const Node &node,
        const NativeBatchPlanningRDD &parent, NativeRDDOutputLayout::Ptr layout,
        NativeHashShuffleBinding::Ptr sealed_hash={}, bool global_ntile=false) {
    auto access=e::CurrentAccess::get();
    const auto sorted=dynamic_cast<const NativeNarrowPlanningRDD *>(&parent);
    const auto sort=c::CurrentAccess::get().cast<const e::SortExec>(parent.region());
    if(sort) {
        require(sorted && sorted->sort_binding() && !sorted->limit_binding(),
            "native Window local Sort lost its actual native certificate");
        sorted->sort_binding()->validate(*sort,sorted->parent()->region()->output(),prepare_native_rdd_output_schema(*sorted->parent()));
    }
    const auto shuffle=sorted && sort?c::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(sorted->parent()):
        e::PlanningBorrow<const NativeShuffledPlanningRDD>{};
    require(!global_ntile || (shuffle && sort->global() && shuffle->range_binding()),
        "Global NTILE requires its actual complete Range Shuffle");
    if(shuffle && (global_ntile || !sort->global()) && (node.partition_spec().empty() || shuffle->hash_binding())) {
        const auto exchange=c::CurrentAccess::get().cast<const e::exchange::ShuffleExchangeExec>(shuffle ? shuffle->region() : e::SparkPlan::Ptr{});
        require(shuffle && exchange && !shuffle->collect_origin() && !shuffle->take_ordered_origin() &&
            parent.context()==shuffle->context() && parent.services()==shuffle->services(),
            "native Window requires its original same-query complete Shuffle");
        shuffle->handle()->validate(shuffle->dependency());
        const auto parts=shuffle->partitions();
        require(parts->size()==size_t(shuffle->handle()->num_partitions()) &&
            parts->size()==shuffle->partition_specs().size() && *parent.partitions()==*parts,
            "native Window requires its complete ordinary reducer domain");
        const auto deps=parent.dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==sorted->parent()->native_core(),
            "native Window Sort lost its actual one-to-one Shuffle parent");
        for(size_t i=0;i<parts->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(i));
            const auto spec=part?std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec()):nullptr;
            require(part && spec && part->spec()==shuffle->partition_specs()[i] && part->index()==int32_t(i) &&
                spec->start_reducer_index==int32_t(i) && spec->end_reducer_index==int32_t(i+1) &&
                dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Window requires matching complete ordinary bucket indices");
        }
        if (global_ntile) {
            const auto binding=shuffle->range_binding();
            binding->validate();
            require(binding->actual()->fast_equals(*exchange) &&
                binding->parent()->native_core()==shuffle->parent()->native_core() &&
                binding->partitioner().num_partitions()==int32_t(parts->size()),
                "Global NTILE changed its prepared Range producer");
            const auto order=node.order_spec(), actual_order=sort->sort_order();
            require(order.size()==actual_order.size(),"Global NTILE Range order width differs");
            for (size_t i=0;i<order.size();++i)
                require(order[i]->fast_equals(*actual_order[i]),"Global NTILE Range order differs");
        } else if(node.partition_spec().empty()) {
            require(exchange->output_partitioning()->num_partitions()==1 &&
                parts->size()==1,
                "native Window global ranking requires original Single Shuffle");
        } else {
            const auto hash=c::CurrentAccess::get().cast<const c::HashPartitioning>(exchange->output_partitioning());
            const auto binding=shuffle->hash_binding();
            require(hash && binding && size_t(hash->num_partitions())==parts->size() &&
                dynamic_cast<const rdd::PartitionIdPassthrough *>(shuffle->dependency()->partitioner().get()),
                "native Window partitioned ranking requires original Hash Shuffle");
            binding->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
            require(bool(window_hash_partitioning(node,parent)),
                "native Window actual Hash tuple does not satisfy its captured clustered requirement");
            const auto groups=node.partition_spec();
            for(size_t i=0;i<binding->input_ordinals().size();++i)
                require(std::any_of(groups.begin(),groups.end(),[&](const auto &group) {
                    const auto key=access.cast<const c::AttributeReference>(group);
                    return key && binding->matches_key(i,*key);
                }),"native Window route is not an authenticated logical grouping key");
        }
        return node.partition_spec().empty()?NativeHashShuffleBinding::Ptr{}:shuffle->hash_binding();
    }
    // Requirements may already be satisfied by a Join, aggregate or other
    // real child. Keep its immediate computed cutoff; the EP verifier proves
    // the full tuple/bucket lineage and complete Narrow coverage before Tasks.
    if(parent.get_num_partitions()==1)return {};
    require(!node.partition_spec().empty(),"native global Window requires one complete actual partition");
    const auto hash=window_hash_partitioning(node,parent);
    require(bool(hash),"native Window child has no matching complete native Hash tuple");
    const auto binding=sealed_hash?sealed_hash:c::NodeFactory<NativeHashShuffleBinding>::make(
        access,hash,parent.region()->output(),layout->storage_schema());
    binding->validate(*hash,parent.region()->output(),layout->storage_schema());
    const auto groups=node.partition_spec();
    for(size_t i=0;i<binding->input_ordinals().size();++i)
        require(std::any_of(groups.begin(),groups.end(),[&](const auto &group) {
            const auto key=access.cast<const c::AttributeReference>(group);
            return key && binding->matches_key(i,*key);
        }),"native Window inherited route is not an actual logical grouping key");
    return binding;
}
NativeHashShuffleBinding::Ptr window_parent_scope(const e::window::WindowExec &node,
        const NativeBatchPlanningRDD &parent,NativeHashShuffleBinding::Ptr sealed_hash={}) {
    auto access=e::CurrentAccess::get();
    native_rdd_compile_detail::validate_window_metadata(node);
    require(!node.uses_global_ntile_phases() || !NativeWindowBinding::global_ntile_counts(node).empty(),
        "Global NTILE phase selection requires a complete constant NTILE window");
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        parent.get_num_partitions()>0 && parent.partitions()->size()==size_t(parent.get_num_partitions()),
        "native Window differs from its actual complete parent domain");
    const auto layout=prepare_native_rdd_output_layout(parent.self());
    layout->validate_owner(parent);
    for(size_t i=0;i<parent.partitions()->size();++i)
        require(parent.partitions()->at(i) && parent.partitions()->at(i)->index()==int32_t(i),
            "native Window parent has inconsistent actual partition indices");
    if(const auto candidate=dynamic_cast<const NativeWindowGroupLimitPlanningRDD *>(&parent)) {
        require(!node.uses_global_ntile_phases(),"Global NTILE cannot consume truncated WindowGroupLimit input");
        candidate->validate();
        for(const auto &named:node.window_expressions()) {
            const auto alias=access.cast<const c::Alias>(named);
            const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):nullptr;
            require(expression && !access.cast<const c::SizeBasedWindowFunction>(expression->window_function()),
                "WindowGroupLimit cannot truncate a partition-size ranking function");
        }
        const auto alias=c::CurrentAccess::get().cast<const c::Alias>(node.window_expressions().at(0));
        const auto expression=alias?c::CurrentAccess::get().cast<const c::WindowExpression>(alias->child()):c::PlanningBorrow<const c::WindowExpression>{};
        const auto frame=expression?c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):c::PlanningBorrow<const c::SpecifiedWindowFrame>{};
        require(frame && frame->frame_type()==c::RowFrame &&
            c::CurrentAccess::get().cast<const c::UnboundedPreceding>(frame->lower()) &&
            c::CurrentAccess::get().cast<const c::CurrentRow>(frame->upper()),
            "WindowGroupLimit cannot truncate a non-expanding ROWS-prefix frame");
        const auto final=candidate->actual();
        require(final->mode()==e::window::WindowGroupLimitMode::Final &&
            final->partition_spec().size()==node.partition_spec().size() &&
            final->order_spec().size()==node.order_spec().size(),
            "native Window requires its matching complete WindowGroupLimit Final");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(final->partition_spec()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window PARTITION differs from WindowGroupLimit Final");
        for(size_t i=0;i<node.order_spec().size();++i)
            require(final->order_spec()[i]->fast_equals(*node.order_spec()[i]),
                "native Window ORDER differs from WindowGroupLimit Final");
        const auto function=access.cast<const c::RankingWindowFunction>(final->rank_like_function());
        require(function && function->binding_matches_input(),"native Window requires an actual bound Final ranking");
        // Only suffixes were removed. Every prefix-frame expression remains
        // valid, including a different rank family sharing the same keys.
        for(const auto &named:node.window_expressions()) {
            const auto window_alias=access.cast<const c::Alias>(named);
            const auto expression=window_alias?access.cast<const c::WindowExpression>(window_alias->child()):nullptr;
            const auto frame=expression?access.cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification()):nullptr;
            require(frame && frame->frame_type()==c::RowFrame &&
                access.cast<const c::UnboundedPreceding>(frame->lower()) && access.cast<const c::CurrentRow>(frame->upper()),
                "WindowGroupLimit cannot truncate a non-prefix Window frame");
        }
        return candidate->hash_binding();
    }
    return complete_window_parent_scope(node,parent,layout,sealed_hash,node.uses_global_ntile_phases());
}
} // namespace

NativeHashShuffleBinding::Ptr qualify_native_window_group_limit_input(
        const e::window::WindowGroupLimitExec &node, const NativeBatchPlanningRDD &parent,
        NativeHashShuffleBinding::Ptr sealed_hash) {
    require(node.mode()==e::window::WindowGroupLimitMode::Final &&
        e::exchange::ValidateRequirements::validate_node(node) &&
        node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        parent.get_num_partitions()>0 && parent.partitions()->size()==size_t(parent.get_num_partitions()),
        "WindowGroupLimit Final requires its complete actual child and requirements");
    const auto layout=prepare_native_rdd_output_layout(parent.self());
    layout->validate_owner(parent);
    for(size_t i=0;i<parent.partitions()->size();++i)
        require(parent.partitions()->at(i) && parent.partitions()->at(i)->index()==int32_t(i),
            "WindowGroupLimit Final has inconsistent actual partition indices");
    return complete_window_parent_scope(node,parent,layout,sealed_hash);
}

std::vector<uint32_t> NativeWindowBinding::global_ntile_counts(const e::window::WindowExec &node) {
    const auto orders=node.order_spec();
    const auto windows=node.window_expressions();
    if (!node.child() || !node.partition_spec().empty() || orders.empty() || windows.empty()) return {};
    auto access=e::CurrentAccess::get();
    const auto attributes=node.child()->output();
    const c::AttributeSeq input(attributes);
    for (const auto &order:orders) {
        const auto key=access.cast<const c::AttributeReference>(order->child());
        const auto index=key?input.index_of(key->expr_id()):-1;
        if (index<0 || !same_key_reference(*key,*attributes[size_t(index)])) return {};
    }
    std::vector<uint32_t> result;
    result.reserve(windows.size());
    for (const auto &named:windows) {
        const auto alias=access.cast<const c::Alias>(named);
        const auto expression=alias?access.cast<const c::WindowExpression>(alias->child()):nullptr;
        const auto tile=expression?access.cast<const c::NTile>(expression->window_function()):nullptr;
        if (!tile || !tile->binding_matches_input() || !expression->resolved()) return {};
        const auto count=tile->definition()->bucket_count();
        if (!count || *count<=0 || tile->definition()->uses_runtime_buckets()) return {};
        const auto spec=expression->window_spec();
        const auto frame=access.cast<const c::SpecifiedWindowFrame>(spec->frame_specification());
        const auto actual_order=spec->order_spec();
        if (!frame || !tile->accepts_frame(*frame) || !spec->partition_spec().empty() ||
            actual_order.size()!=orders.size()) return {};
        for (size_t i=0;i<orders.size();++i)
            if (!actual_order[i]->fast_equals(*orders[i])) return {};
        result.push_back(uint32_t(*count));
    }
    return result;
}

bool NativeWindowBinding::global_ntile_order_matches(d::Connection &connection, const e::window::WindowExec &node,
        const NativeRankContract &rank) {
    const auto attributes=node.child()->output();
    if (rank.data_columns!=attributes.size()) return false;
    if (rank.role==NativeRankRole::Prefix) return rank.keys.empty() && rank.key_types.empty();
    const auto orders=window_orders(connection,node);
    if (rank.keys.size()!=orders.size() || rank.key_types.size()!=orders.size()) return false;
    const c::AttributeSeq input(attributes);
    auto access=e::CurrentAccess::get();
    for (size_t i=0;i<orders.size();++i) {
        const auto &order=orders[i];
        const auto key=access.cast<const c::AttributeReference>(order->child());
        if (!key) return false;
        const auto ordinal=input.index_of(key->expr_id());
        if (ordinal<0 || !(rank.keys[i]==NativeTopNKey{uint32_t(ordinal),
                !order->direction().is_ascending(),order->null_ordering().is_nulls_first()}) ||
            rank.key_types[i]!=native_physical::comparison(key->data_type()).domain) return false;
    }
    return true;
}

NativeWindowBinding::GCArgs NativeWindowBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::window::WindowExec> node, e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    auto actual = access.cast<const e::window::WindowExec>(clone_native_region(node));
    auto layout = prepare_native_rdd_output_layout(parent);
    auto hash = window_parent_scope(*node, *parent);
    validate_prepared(*node, actual, layout, hash, *parent);
    revalidate_prepared(connection, *node, actual, layout, hash);
    auto orders=c::FieldCodec<c::SortOrder::Ordering>::store(access,window_orders(connection,*node));
    return {{access.member(actual), access.member(layout), access.member(hash),std::move(orders)}};
}
NativeWindowBinding::NativeWindowBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
e::PlanningBorrow<const e::window::WindowExec> NativeWindowBinding::actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
NativeRDDOutputLayout::Ptr NativeWindowBinding::input_layout() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
NativeHashShuffleBinding::Ptr NativeWindowBinding::hash_binding() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
bool NativeWindowBinding::direct_hash_input() const {
    if(!hash_binding())return false;
    auto access=e::CurrentAccess::get();
    const auto sorted=access.cast<const NativeNarrowPlanningRDD>(input_layout()->owner());
    if(!sorted || !access.cast<const e::SortExec>(sorted->region()))return false;
    const auto shuffle=access.cast<const NativeShuffledPlanningRDD>(sorted->parent());
    return shuffle && shuffle->hash_binding()==hash_binding();
}
c::SortOrder::Ordering NativeWindowBinding::orders() const {
    auto access=e::CurrentAccess::get();return c::FieldRead<StoredOrdering>::read(access,fields_.get<3>());
}
void NativeWindowBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeWindowBinding::validate(const e::window::WindowExec &node, const NativeBatchPlanningRDD &parent) const {
    validate_prepared(node, actual(), input_layout(), hash_binding(), parent);
}
void NativeWindowBinding::validate_prepared(const e::window::WindowExec &node,
        e::PlanningBorrow<const e::window::WindowExec> actual, NativeRDDOutputLayout::Ptr layout,
        NativeHashShuffleBinding::Ptr hash, const NativeBatchPlanningRDD &parent) {
    StartupTrace trace_timing("master", "native_region.window_validate");
    require(actual && layout->owner() == parent.self() && node.fast_equals(*actual),
        "native Window immutable actual plan/parent differs");
    require(window_parent_scope(node, parent,hash) == hash, "native Window Hash binding differs from its actual immutable owner");
    layout->validate_against_default_schema(parent);
}
void NativeWindowBinding::revalidate(d::Connection &connection, const e::window::WindowExec &node) const {
    revalidate_prepared(connection, node, actual(), input_layout(), hash_binding());
    const auto previous=orders(),current=window_orders(connection,node);
    require(previous.size()==current.size(),"native Window ordering certificate width changed");
    for(size_t i=0;i<previous.size();++i)
        require(previous[i]->native_binding() && current[i]->native_binding() &&
            *previous[i]->native_binding()==*current[i]->native_binding(),
            "native Window ordering certificate changed in the actual compile environment");
}
void NativeWindowBinding::revalidate_prepared(d::Connection &connection, const e::window::WindowExec &node,
        e::PlanningBorrow<const e::window::WindowExec> actual, NativeRDDOutputLayout::Ptr layout,
        NativeHashShuffleBinding::Ptr hash) {
    validate_prepared(node, actual, layout, hash, *layout->owner());
    auto access = e::CurrentAccess::get();
    if(const auto candidate=access.cast<const NativeWindowGroupLimitPlanningRDD>(layout->owner())) {
        // validate_prepared authenticated the actual Final / Partial / Hash
        // chain. Its ordered output is a computed producer, not a Sort RDD.
        const auto final=candidate->actual();
        const auto sorted=access.cast<const NativeNarrowPlanningRDD>(candidate->parent());
        const auto sort=access.cast<const e::SortExec>(final->child());
        if(sort) {
            require(sorted && sorted->sort_binding(),"native Window Final parent lost its actual Sort binding");
            sorted->sort_binding()->revalidate(connection,*sort);
        }
        CatalystExpressionCompiler candidate_compiler(connection,c::AttributeSeq(final->child()->output()));
        const auto required_ordering = final->required_child_ordering();
        for (const auto &order : required_ordering.at(0))
            (void)candidate_compiler.bind_order(order);
        for(const auto &order:final->output_ordering())
            (void)candidate_compiler.bind_order(order);
        const auto frame=c::NodeFactory<c::SpecifiedWindowFrame>::make(access,c::RowFrame,
            c::NodeFactory<c::UnboundedPreceding>::make(access),c::NodeFactory<c::CurrentRow>::make(access));
        const auto spec=c::NodeFactory<c::WindowSpecDefinition>::make(access,final->partition_spec(),final->order_spec(),frame);
        const auto expression=c::NodeFactory<c::WindowExpression>::make(access,final->rank_like_function(),spec);
        // Restore the existing definition; issuing a replacement here would
        // hide a foreign provider or a changed native binding environment.
        (void)compile_native_ranking_window_expression(connection,*expression,c::AttributeSeq(final->child()->output()));
    } else if(const auto sorted=access.cast<const NativeNarrowPlanningRDD>(layout->owner());
            sorted && access.cast<const e::SortExec>(node.child())) {
        sorted->sort_binding()->revalidate(connection,*access.cast<const e::SortExec>(node.child()));
    }
    (void)window_orders(connection,node);
    const c::AttributeSeq input(node.child()->output());
    for (const auto &named : node.window_expressions()) {
        const auto alias = access.cast<const c::Alias>(named);
        const auto expression = access.cast<const c::WindowExpression>(alias->child());
        const auto ready=access.cast<const c::WindowExpression>(completed_native_subqueries(expression));
        (void)compile_native_basic_window_expression(connection, *ready, input);
    }
}
} // namespace lemo

namespace lemo {
void NativeCollectLimitBinding::validate_source(const execution::CollectLimitExec &node, const NativeBatchPlanningRDD &parent) {
    require(node.offset() >= 0 && (node.limit() >= 0 ||
        (node.limit() == -1 && node.offset() > 0)), "native Collect bounds are outside this increment");
    require_collect_child(node, parent);
    require(parent.get_num_partitions() >= 0, "native Collect requires its actual partition domain");
}
void NativeTakeOrderedBinding::validate_source(const execution::TakeOrderedAndProjectExec &node, const NativeBatchPlanningRDD &parent) {
    (void)take_ordered_bounds(node, NativeTakeOrderedScope::Candidate);
    const auto input = node.child()->output();
    (void)take_ordered_ordinals(node, input);
    require_take_ordered_child(node, parent, input);
    require(parent.get_num_partitions() >= 0, "native TakeOrdered requires its actual partition domain");
}
void NativeWindowBinding::validate_source(const execution::window::WindowExec &node, const NativeBatchPlanningRDD &parent) {
    (void)window_parent_scope(node, parent);
}
} // namespace lemo
