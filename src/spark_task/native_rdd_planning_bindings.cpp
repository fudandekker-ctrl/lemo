#include "lemo/spark_task/scalar_eval.hpp"
#include "lemo/execution/expand_exec.hpp"
#include "lemo/spark_task/aggregate.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/spark_task/native_rdd_planning_bindings.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/unary.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_ranking_window.hpp"
#include "lemo/duckdb/types.hpp"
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
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
bool same_key_reference(const c::Attribute &reference, const c::Attribute &input) {
    // FinishAnalysis removes SubqueryAlias nodes without rewriting reference
    // qualifiers. BindReferences resolves by ExprId, never qualifier text.
    // BindReferences takes nullability from the actual input; a conservative
    // nullable reference remains legal after InferFilters strengthens its input.
    // Reject an unsound non-NULL reference and seal actual input facts separately.
    if (input.nullable() && !reference.nullable()) return false;
    return reference.with_qualifier({})->with_nullability(input.nullable())->fast_equals(*input.with_qualifier({}));
}
std::vector<uint32_t> hash_ordinals(const c::HashPartitioning &partitioning,
        const e::SparkPlan::Attributes &input, const Schema &schema) {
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
        case d::LogicalTypeId::VARCHAR: case d::LogicalTypeId::BLOB: break;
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
        e::PlanningBorrow<const c::HashPartitioning> partitioning, e::SparkPlan::Attributes input, Schema schema) {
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
void NativeHashShuffleBinding::validate(const c::HashPartitioning &partitioning,
        const e::SparkPlan::Attributes &current_input, const Schema &current_schema) const {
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
        e::PlanningBorrow<const e::SortExec> sort, Schema schema) {
    auto input = sort->child()->output();
    auto original = sort->sort_order();
    auto orders = bind_sort_orders(connection, *sort);
    auto ordinals = sort_ordinals(*sort);
    auto stored_input = c::FieldCodec<e::SparkPlan::Attributes>::store(access, input);
    auto stored_original = c::FieldCodec<c::SortOrder::Ordering>::store(access, original);
    auto stored_orders = c::FieldCodec<c::SortOrder::Ordering>::store(access, orders);
    return {{std::move(stored_input), c::qualify_native(std::move(schema)), std::move(stored_original),
        std::move(stored_orders), std::move(ordinals), sort->global(), sort->test_spill_frequency()}};
}
NativeSortBinding::NativeSortBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::make_tuple(std::move(args.fields))) {}
e::SparkPlan::Attributes NativeSortBinding::input() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredAttributes>::read(access, std::get<0>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeSortBinding::original_orders() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<2>(fields_.get<0>()));
}
c::SortOrder::Ordering NativeSortBinding::orders() const {
    auto access = e::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, std::get<3>(fields_.get<0>()));
}
void NativeSortBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeSortBinding::validate(const e::SortExec &sort, const e::SparkPlan::Attributes &current_input,
        const Schema &schema) const {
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
    const bool fixed_source=[&] {
        auto access=e::CurrentAccess::get();auto input=parent;if(!input)return false;
        while(const auto narrow=access.cast<const NativeNarrowPlanningRDD>(input)) {
            if(!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region()))return false;
            for(const auto &expression:narrow->region()->expressions())if(!expression || !expression->deterministic())return false;
            input=narrow->parent();
        }
        return bool(access.cast<const NativeDataSourcePlanningRDD>(input));
    }();
    require(range && sort && sort->global() && parent && (find_native_partition_input(*parent) || fixed_source) &&
        sort->child()->fast_equals(*exchange) && exchange->child()->fast_equals(*parent->region()) &&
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
    const auto schema=native_rdd_task_output_schema(*parent);
    auto binding=c::NodeFactory<NativeSortBinding>::make(access,session->connection(),sort,schema);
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
    const auto orders=binding->orders();const auto layout=native_rdd_output_layout(parent());
    std::vector<NativeTopNKey> result;
    for(size_t i=0;i<orders.size();++i) {
        const auto ordinal=binding->input_ordinals().at(i);
        require(ordinal && *ordinal<layout->business_to_storage().size(),"Range key no longer names its original child occurrence");
        const auto storage=layout->business_to_storage().at(*ordinal);
        require(!native_value_codec_type(layout->business_attributes().at(*ordinal)->data_type()) &&
            native_range_type(layout->business_attributes().at(*ordinal)->data_type()),"Range key comparison is unsupported");
        result.push_back({storage,!orders[i]->direction().is_ascending(),orders[i]->null_ordering().is_nulls_first()});
    }
    return result;
}
void NativeRangeShuffleBinding::validate() const {
    const auto sort=e::CurrentAccess::get().local(std::get<1>(fields_.get<0>()));
    require_range_declaration(actual(),sort,parent(),std::get<4>(fields_.get<0>()).get());
    e::CurrentAccess::get().local(std::get<3>(fields_.get<0>()))->validate(*sort,parent()->region()->output(),
        native_rdd_task_output_schema(*parent()));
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
NativeRDDOutputLayout::GCArgs NativeRDDOutputLayout::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const NativeBatchPlanningRDD> owner, std::optional<Schema> storage) {
    auto attributes = actual_attributes(owner);
    Schema schema; std::vector<uint32_t> mapping; std::optional<uint32_t> row_carrier;
    if (attributes.empty()) {
        const auto narrow = access.cast<const NativeNarrowPlanningRDD>(owner);
        const auto project = ::lemo::native_project_view(owner->region());
        // This is the expected storage layout of an actual zero-field RDD,
        // not permission to fabricate rows. The compiler must still issue a
        // NativeRowDomainBinding for the exact native root before sealing it.
        const bool narrow_rows = narrow &&
            ((project && project->project_list().empty()) ||
             access.cast<const e::ExpandExec>(owner->region()) ||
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
            (!owner->get_num_partitions() && access.cast<const NativeLocalTablePlanningRDD>(owner)),
            "native zero-column output requires an actual supported row-domain owner");
        schema = {{1, "__native_rdd_row_domain", {TypeKind::BigInt}, false}};
        require(!storage || *storage == schema, "native zero-column storage differs from canonical row carrier layout");
        row_carrier = 0;
    } else {
        if (storage) {
            validate_storage_schema(*storage);
            require(storage->size() == attributes.size(), "native RDD storage output width differs from physical output");
            for (size_t i = 0; i < attributes.size(); ++i)
                require((*storage)[i].type == encode_duckdb_storage_type(native_boundary_storage_type(attributes[i]->data_type())) &&
                    (!attributes[i]->nullable() || (*storage)[i].nullable),
                    "native RDD storage output type/nullability differs from physical output");
            schema = std::move(*storage);
        } else for (const auto &attribute : attributes) {
            const auto name = "__native_rdd_slot_" + std::to_string(schema.size() + 1);
            schema.push_back({uint32_t(schema.size() + 1), name,
                encode_duckdb_storage_type(native_boundary_storage_type(attribute->data_type())), attribute->nullable()});
        }
        for (uint32_t i = 0; i < attributes.size(); ++i) mapping.push_back(i);
    }
    validate_storage_schema(schema);
    auto stored_attributes = c::FieldCodec<e::SparkPlan::Attributes>::store(access, attributes);
    return {{access.member(owner), std::move(stored_attributes), c::qualify_native(std::move(schema)),
        std::move(mapping), row_carrier}};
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
void NativeRDDOutputLayout::validate(const NativeBatchPlanningRDD &actual_owner, const Schema &schema) const {
    const auto local_owner = owner();
    require(local_owner == actual_owner.self() && same_attributes(actual_attributes(local_owner), business_attributes()) &&
        schema == storage_schema(), "native output layout differs from actual RDD owner/physical schema");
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
        require(decode_duckdb_type(storage_schema()[i].type).EqualsIncludingCollation(native_boundary_storage_type(root.types[i])),
            "native output carrier type differs from sealed storage schema");
}
NativeRDDOutputLayout::Ptr native_rdd_output_layout(e::PlanningBorrow<const NativeBatchPlanningRDD> owner,
        const std::optional<Schema> &schema) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<NativeRDDOutputLayout>::make(access, owner, schema);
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

void require_take_ordered_child(const e::TakeOrderedAndProjectExec &node,const NativeBatchPlanningRDD &parent) {
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()),
        "native TakeOrdered parent differs from actual child computation");
}
std::vector<uint32_t> take_ordered_ordinals(const e::TakeOrderedAndProjectExec &node) {
    const auto input=node.child()->output();const c::AttributeSeq attributes(input);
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
c::SortOrder::Ordering bind_take_ordered(d::Connection &connection,const e::TakeOrderedAndProjectExec &node) {
    const auto ordinals=take_ordered_ordinals(node);
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.child()->output()));
    c::SortOrder::Ordering result;
    for(size_t i=0;i<node.sort_order().size();++i) {
        const auto key=node.sort_order()[i];const auto qualified=key->native_binding()?key:compiler.bind_order(key);
        const auto bound=compiler.compile_order(*qualified);
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(bound.expression.get());
        require(reference && reference->Index()==ordinals[i] && reference->GetReturnType().EqualsIncludingCollation(
            node.child()->output()[ordinals[i]]->data_type()),"native TakeOrdered ordering requires unchanged native input slots");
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
    auto actual = access.cast<const e::CollectLimitExec>(node->clone());
    const auto bounds = collect_bounds(*node, scope);
    auto layout = native_rdd_output_layout(parent);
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
    require(node.fast_equals(*actual) && node.offset() >= 0 &&
        (node.limit() >= 0 || (node.limit() == -1 && node.offset() > 0)),
        "native Collect immutable phase or supported bounds differ");
    layout->validate(parent, native_rdd_task_output_schema(parent));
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
    auto actual = access.cast<const e::TakeOrderedAndProjectExec>(node->clone());
    const auto bounds = take_ordered_bounds(*node, scope);
    auto layout = native_rdd_output_layout(parent);
    auto orders = bind_take_ordered(connection, *node);
    auto ordinals = take_ordered_ordinals(*node);
    validate_prepared(*node, actual, scope, bounds.count, bounds.skip, layout, orders, ordinals, *parent);
    if (scope == NativeTakeOrderedScope::Final) {
        CatalystExpressionCompiler compiler(connection, c::AttributeSeq(node->child()->output()));
        for (const auto &project : node->project_list()) (void)compiler.compile(project);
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
    require(node.fast_equals(*actual) &&
        node.limit() > 0 && node.offset() >= 0 && node.offset() < node.limit() && parent.get_num_partitions() > 0,
        "native TakeOrdered immutable phase or supported bounds differ");
    const auto bounds = take_ordered_bounds(node, scope);
    require(bounds.count == count && bounds.skip == skip && take_ordered_ordinals(node) == ordinals &&
        orders.size() == node.sort_order().size(), "native TakeOrdered phase bounds/order changed");
    layout->validate(parent, native_rdd_task_output_schema(parent));
    require(same_attributes(layout->business_attributes(), node.child()->output()),
        "native TakeOrdered phase requires complete actual child output");
    const auto shuffle = dynamic_cast<const NativeShuffledPlanningRDD *>(&parent);
    if (scope == NativeTakeOrderedScope::Candidate) {
        require(parent.get_num_partitions() > 1, "native TakeOrdered Candidate requires multiple actual partitions");
        require_take_ordered_child(node, parent);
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
        require_take_ordered_child(node, parent);
    }
}
void NativeTakeOrderedBinding::revalidate(d::Connection &connection, const e::TakeOrderedAndProjectExec &node) const {
    require(node.fast_equals(*actual()), "native TakeOrdered ordering actual owner changed");
    const auto current = bind_take_ordered(connection, node); const auto previous = orders();
    require(current.size() == previous.size(), "native TakeOrdered native ordering width changed");
    for (size_t i = 0; i < previous.size(); ++i)
        require(current[i]->fast_equals(*previous[i]), "native TakeOrdered native ordering qualification changed");
}

NativeLimitBinding::GCArgs NativeLimitBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::BaseLimitExec> node, e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    auto actual = access.cast<const e::BaseLimitExec>(node->clone());
    const auto global = access.cast<const e::GlobalLimitExec>(node);
    const auto scope = global ? NativeLimitScope::Global : NativeLimitScope::Local;
    const auto upper = node->limit(); const auto offset = global ? global->offset() : 0;
    const auto bounds = native_limit_bounds(*node);
    auto layout = native_rdd_output_layout(parent);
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
    layout->validate(parent, native_rdd_task_output_schema(parent));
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

bool distinct_integer_key(const c::Attribute &key) {
    return !key.data_type().HasAlias() && !key.type_annotations() &&
        (key.data_type() == d::LogicalType::INTEGER || key.data_type() == d::LogicalType::BIGINT);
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
            native_rdd_task_output_schema(*sorted)==native_rdd_task_output_schema(*source) &&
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
e::PlanningBorrow<const NativeAggregatePlanningRDD> global_distinct_keys_producer(
        const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent) {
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
        const auto hash = access.cast<const c::HashPartitioning>(shuffle->region()->output_partitioning());
        require(hash && shuffle->hash_binding() && shuffle->hash_binding()->input_ordinals().size() == producer->phase_binding()->group_input_ordinals().size() &&
            hash->num_partitions() == shuffle->get_num_partitions(), "DISTINCT keys require a complete Hash Shuffle");
        shuffle->handle()->validate(shuffle->dependency());
        shuffle->hash_binding()->validate(*hash, producer->region()->output(), shuffle->input_schema());
        for (size_t i = 0; i < producer->phase_binding()->group_input_ordinals().size(); ++i) {
            const auto key = access.cast<const c::AttributeReference>(producer->region()->output()[i]);
            require(key && shuffle->hash_binding()->input_ordinals()[i] == uint32_t(c::AttributeSeq(producer->region()->output()).index_of(key->expr_id())) &&
                shuffle->hash_binding()->matches_key(i, *key), "DISTINCT Hash key identity/order differs");
        }
    } else {
        require(access.cast<const c::SinglePartition>(parent->region()->output_partitioning()) && parent->get_num_partitions() == 1,
            "local DISTINCT keys require an actual Single input domain");
    }
    return producer;
}
void validate_distinct_producer(NativeCountDistinctRole role,
        const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent,
        const e::PlanningBorrow<const NativeAggregatePlanningRDD> &producer) {
    if (role == NativeCountDistinctRole::GlobalKeys) {
        require(global_distinct_keys_producer(parent) == producer, "DISTINCT local key producer changed");
    } else if (role == NativeCountDistinctRole::PartialCount) {
        const auto actual = e::CurrentAccess::get().cast<const NativeAggregatePlanningRDD>(parent);
        require(actual && actual == producer && actual->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            !actual->phase_binding()->group_input_ordinals().empty() && actual->phase_binding()->group_input_ordinals().size() <= 2, "DISTINCT COUNT lost its complete deduplicated key input");
        const auto source = actual->phase_binding()->input_layout()->owner();
        validate_distinct_producer(NativeCountDistinctRole::GlobalKeys, source, actual->phase_binding()->distinct_producer());
    } else if (role == NativeCountDistinctRole::FinalCount) {
        require(producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::PartialCount,
            "DISTINCT Final lost its actual prepared COUNT Partial");
        validate_distinct_producer(NativeCountDistinctRole::PartialCount, producer->parent(), producer->phase_binding()->distinct_producer());
    }
}
void validate_local_final_domain(const e::PlanningBorrow<const NativeBatchPlanningRDD> &parent,
        const e::PlanningBorrow<const NativeAggregatePlanningRDD> &partial,
        NativeCountDistinctRole role, const std::vector<e::PlanningBorrow<const c::NamedExpression>> &groups) {
    auto access = e::CurrentAccess::get();
    const auto expanded_keys = access.cast<const NativeAggregatePlanningRDD>(partial->parent());
    const auto expanded_output = expanded_keys ? expanded_keys->region()->output() : e::SparkPlan::Attributes{};
    bool same_groups = expanded_output.size() >= groups.size();
    for (size_t i = 0; same_groups && i < groups.size(); ++i)
        same_groups = groups[i]->semantic_equals(*expanded_output[i]);
    const bool expanded_counts = expanded_keys && same_groups &&
        expanded_keys->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
        expanded_keys->phase_binding()->group_input_ordinals().size() >= groups.size() + 3 &&
        (native_multi_count_distinct_filters(partial->phase_binding()->request().aggregate_expressions,expanded_keys->region()->output()) ||
         // The immutable Partial was qualified against its entire physical
         // mixed profile at construction. This check proves its input domain;
         // native definitions are restored separately by revalidate_prepared.
         (partial->phase_binding()->states().size() >= 3 &&
          expanded_keys->region()->output().size() == expanded_keys->phase_binding()->group_input_ordinals().size() + expanded_keys->phase_binding()->states().size() &&
          !expanded_keys->phase_binding()->states().empty()));
    if (expanded_counts) validate_distinct_producer(NativeCountDistinctRole::GlobalKeys,expanded_keys->parent(),
        expanded_keys->phase_binding()->distinct_producer());
    const auto expanded_owner = native_expand_input(*partial->parent());
    const auto expanded_node = expanded_owner ? access.cast<const e::ExpandExec>(expanded_owner->region()) : e::PlanningBorrow<const e::ExpandExec>{};
    const bool mixed_keys = role == NativeCountDistinctRole::GlobalKeys && groups.size() >= 3 &&
        partial->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys && expanded_node &&
        native_mixed_multi_count_distinct_expansion(expanded_node->projections(),expanded_node->output(),expanded_node->child()->output());
    const bool single = (bool(access.cast<const c::SinglePartition>(parent->region()->output_partitioning())) &&
        bool(access.cast<const c::SinglePartition>(partial->region()->output_partitioning()))) ||
        (((role == NativeCountDistinctRole::FinalCount && groups.empty()) || expanded_counts || mixed_keys) && parent == partial &&
         parent->get_num_partitions() == 1 && partial->get_num_partitions() == 1 &&
         parent->region()->output_partitioning()->num_partitions() == 1);
    // Spark AllTuples also accepts an actual one-partition scalar Partial whose
    // hidden grouping key leaves UnknownPartitioning(1), rather than Single.
    const auto current = parent->partitions(), produced = partial->partitions();
    if (single) {
        require(current->size() == 1 && produced->size() == 1, "local Single Final has an invalid partition domain");
    } else {
        // Only the same-column DISTINCT path may finalize in its existing
        // complete Hash buckets. No generic local grouped Final is authorized.
        require(parent == partial && role == NativeCountDistinctRole::FinalCount && groups.size() == 1 &&
            partial->phase_binding()->distinct_role() == NativeCountDistinctRole::PartialCount,
            "local Hash Final requires its actual prepared DISTINCT Partial");
        validate_distinct_producer(NativeCountDistinctRole::PartialCount, partial->parent(),
            partial->phase_binding()->distinct_producer());
        const auto keys = partial->parent()->region()->output();
        require(keys.size() == 2 + partial->phase_binding()->distinct_producer()->phase_binding()->states().size() && keys[0]->expr_id() == keys[1]->expr_id() &&
            groups[0]->semantic_equals(*keys[0]), "local Hash Final requires identical grouping and DISTINCT keys");
        const auto hash = access.cast<const c::HashPartitioning>(partial->region()->output_partitioning());
        require(hash && !hash->expressions().empty() && hash->num_partitions() == partial->get_num_partitions() &&
            current->size() == produced->size() && !produced->empty(), "local Hash Final partition domain differs");
        for (const auto &key : hash->expressions())
            require(key->semantic_equals(*groups[0]), "local Hash Final partitions by an unrelated key");
    }
    for (size_t i = 0; i < current->size(); ++i)
        require(current->at(i) == produced->at(i) && current->at(i)->index() == int32_t(i),
            "local Final changed its actual Partial partition mapping");
}

}
NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::aggregate::HashAggregateExec> node,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, Schema schema) {
    return prepare_actual(access, connection, access.cast<const e::aggregate::HashAggregateExec>(node->clone()), false, parent, std::move(schema));
}
NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::aggregate::SortAggregateExec> node,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, Schema schema) {
    return prepare_actual(access, connection, access.cast<const e::aggregate::SortAggregateExec>(node->clone()), true, parent, std::move(schema));
}
NativeAggregatePhaseBinding::GCArgs NativeAggregatePhaseBinding::prepare_actual(e::PlanningOwnerAccess &access,
        d::Connection &connection, e::SparkPlan::Ptr actual, bool is_sort,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent, Schema schema) {
    auto input_ordering = actual->required_child_ordering().at(0);
    auto output_ordering = actual->output_ordering();
    auto request = aggregate_request(*actual);
    auto input = parent->region()->output();
    auto input_layout = native_rdd_output_layout(parent, schema);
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
    const bool mixed = !is_sort && request.aggregate_expressions.size() >= 2 && request.grouping_expressions.size() <= 1 &&
        request.aggregate_expressions.back() && request.aggregate_expressions.back()->mode() == c::AggregateMode::Partial &&
        request.aggregate_expressions.back()->is_distinct() &&
        std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end()-1,[](const auto &call) {
            return call && call->mode() == c::AggregateMode::PartialMerge && !call->is_distinct();
        });
    NativeCountDistinctRole distinct_role = NativeCountDistinctRole::None;
    bool multi_distinct_upper = false;
    bool key_only_complete=false;
    e::PlanningBorrow<const NativeAggregatePlanningRDD> distinct_producer;
    if (keys_only) {
        const auto width = request.grouping_expressions.size();
        require(width > 0 && width <= size_t(std::numeric_limits<int32_t>::max()) && request.aggregate_attributes.empty() &&
            request.result_expressions.size() == width, "DISTINCT key phase requires a nonempty qualified key tuple");
        for (size_t i = 0; i < width; ++i) {
            const auto key = access.cast<const c::AttributeReference>(request.grouping_expressions[i]);
            require(key && distinct_integer_key(*key) && request.result_expressions[i]->to_attribute()->fast_equals(*key),
                "DISTINCT keys must retain exact INTEGER/BIGINT attributes");
        }
        if (!request.required_child_distribution_expressions) {
            require(request.initial_input_buffer_offset == 0, "DISTINCT local keys have invalid buffer offset");
            if (native_expand_in_local_lineage(*parent)) {
                require(width>=3,"expanded DISTINCT keys require the complete multi-set tuple");
                const auto expand_owner = native_expand_input(*parent);
                const auto expand = expand_owner ? access.cast<const e::ExpandExec>(expand_owner->region()) : e::PlanningBorrow<const e::ExpandExec>{};
                require(expand && expand->output().size() == width && native_multi_count_distinct_expansion(expand->projections(),expand->output(),expand->child()->output()),
                    "expanded DISTINCT keys require the actual multi-set Expand producer");
                for (size_t i = 0; i < width; ++i)
                    require(request.grouping_expressions[i]->to_attribute()->fast_equals(*expand->output()[i]),
                        "expanded DISTINCT keys changed the complete tuple");
            }
            distinct_role = NativeCountDistinctRole::LocalKeys;
        } else {
            require(request.initial_input_buffer_offset == int32_t(width) && request.required_child_distribution_expressions->size() == width,
                "DISTINCT global key distribution width differs");
            for (size_t i = 0; i < width; ++i)
                require(request.required_child_distribution_expressions->at(i)->semantic_equals(*request.grouping_expressions[i]),
                    "DISTINCT global key distribution order differs");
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
            } else {
                distinct_role = NativeCountDistinctRole::GlobalKeys;
                distinct_producer = global_distinct_keys_producer(parent);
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
    phase = keys_only ? (key_only_complete ? c::AggregateMode::Complete :
        distinct_role == NativeCountDistinctRole::GlobalKeys ? c::AggregateMode::PartialMerge : c::AggregateMode::Partial) :
        mixed ? c::AggregateMode::Partial : request.aggregate_expressions.front()->mode();
    require(keys_only || phase==c::AggregateMode::Partial || phase==c::AggregateMode::Final ||
        (!is_sort && phase==c::AggregateMode::PartialMerge) ||
        (is_sort && phase==c::AggregateMode::Complete),
        is_sort ? "native Sort aggregate RDD requires Partial, Final or Complete" :
            "native aggregate RDD currently supports Partial or Final only");
    const bool expanded_input = native_expand_in_local_lineage(*parent);
    if (expanded_input && keys_only) require(request.grouping_expressions.size() >= 3,
        "Expand key-only aggregation requires the qualified multi-set tuple");
    if (expanded_input && !keys_only) {
        require(!keys_only && !is_sort && phase == c::AggregateMode::Partial,
            "Expand aggregation requires ordinary Hash Partial COUNT");
        for (const auto &expression : request.aggregate_expressions) {
            require(expression && expression->mode() == c::AggregateMode::Partial &&
                !expression->is_distinct() && !expression->filter() &&
                native_count_role(*expression->aggregate_function()) != NativeCountRole::None,
                "Expand aggregation supports ordinary native COUNT only");
            const auto children = expression->aggregate_function()->children();
            require(children.empty() || (children.size() == 1 && access.cast<const c::AttributeReference>(children[0])),
                "Expand COUNT argument requires its actual input column");
        }
    }
    if (is_sort) {
        require((request.grouping_expressions.size()==1 || (keys_only && !request.grouping_expressions.empty())) &&
            parent->get_num_partitions()>0,
            "native SortAggregate requires one ordinary key or a complete key-only tuple and a nonzero actual partition domain");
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
        require(native_join_hash_type(type,true) && !type.HasAlias() && type.id()!=d::LogicalTypeId::UUID &&
            type.id()!=d::LogicalTypeId::TIMESTAMP_TZ &&
            (!annotations || (annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null())),
            "native aggregate grouping is outside the qualified scalar domain");
        auto prepared=prepare_native_grouping_key(connection,d::make_uniq<d::BoundReferenceExpression>(type,0));
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(prepared.key.get());
        require(!prepared.requires_representative && reference && reference->Index()==0 &&
            reference->GetReturnType().EqualsIncludingCollation(type),"native aggregate grouping requires unchanged native scalar identity");
        groups.push_back(uint32_t(ordinal));
    }
    const auto integer_column = [&](const auto &expression) {
        const auto attribute = access.cast<const c::AttributeReference>(expression);
        return attribute && distinct_integer_key(*attribute);
    };
    const auto ordinary_count = [&](const auto &call) {
        if (!call || call->is_distinct() || call->filter() || native_count_role(*call->aggregate_function()) == NativeCountRole::None)
            return false;
        const auto arguments = call->aggregate_function()->children();
        return std::all_of(arguments.begin(),arguments.end(),integer_column);
    };
    const auto expanded_owner = native_expand_input(*parent);
    const auto expanded_node = expanded_owner ? access.cast<const e::ExpandExec>(expanded_owner->region()) : e::PlanningBorrow<const e::ExpandExec>{};
    const bool regular_keys = !is_sort && groups.size() >= 3 && !request.aggregate_expressions.empty() &&
        std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),ordinary_count);
    if (regular_keys && phase == c::AggregateMode::Partial && expanded_node &&
            std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[&](const auto &call) {
                return native_mixed_multi_count_distinct_regular(*call,expanded_node->projections(),expanded_node->output(),expanded_node->child()->output());
            })) {
        require(native_mixed_multi_count_distinct_keys(expanded_node->projections(),expanded_node->output(),expanded_node->child()->output()) ==
            std::optional<size_t>(groups.size()), "mixed DISTINCT key width differs");
        for (size_t i = 0; i < groups.size(); ++i) require(request.grouping_expressions[i]->fast_equals(*expanded_node->output()[i]),
            "mixed multiple DISTINCT COUNT dropped its gid key tuple");
        distinct_role = NativeCountDistinctRole::LocalKeys;
    } else if (regular_keys && phase == c::AggregateMode::Final) {
        const auto shuffled = access.cast<const NativeShuffledPlanningRDD>(parent);
        const auto candidate = access.cast<const NativeAggregatePlanningRDD>(shuffled ? shuffled->parent() : parent);
        const auto owner = candidate ? native_expand_input(*candidate->parent()) : e::PlanningBorrow<const NativeNarrowPlanningRDD>{};
        const auto expand = owner ? access.cast<const e::ExpandExec>(owner->region()) : e::PlanningBorrow<const e::ExpandExec>{};
        if (candidate && candidate->phase_binding()->distinct_role() == NativeCountDistinctRole::LocalKeys &&
                expand && std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),[&](const auto &call) {
                    return native_mixed_multi_count_distinct_regular(*call,expand->projections(),expand->output(),expand->child()->output());
                })) {
            const auto producer = global_distinct_keys_producer(parent);
            require(producer->phase_binding()->group_input_ordinals().size() == groups.size() && producer->phase_binding()->states().size() == request.aggregate_expressions.size(),
                "mixed multiple DISTINCT merge lost its regular COUNT producer");
            for (size_t i = 0; i < groups.size(); ++i) require(request.grouping_expressions[i]->fast_equals(*producer->region()->output()[i]),
                "mixed multiple DISTINCT merge changed its complete gid tuple");
            distinct_role = NativeCountDistinctRole::GlobalKeys; distinct_producer = producer;
        }
    }
    // Optional qualification must not narrow any existing ordinary COUNT domain.
    if (!keys_only && !is_sort && !expanded_input && !groups.empty() && groups.size() <= 2 &&
            std::all_of(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),ordinary_count) &&
            std::all_of(request.grouping_expressions.begin(),request.grouping_expressions.end(),integer_column)) {
        if (phase == c::AggregateMode::Partial) distinct_role = NativeCountDistinctRole::LocalKeys;
        else if (phase == c::AggregateMode::PartialMerge) {
            require(request.required_child_distribution_expressions && request.initial_input_buffer_offset == int32_t(groups.size()) &&
                input.size() == groups.size() + request.aggregate_expressions.size() && request.required_child_distribution_expressions->size() == groups.size(),
                "mixed key merge layout differs");
            distinct_role = NativeCountDistinctRole::GlobalKeys;
            distinct_producer = global_distinct_keys_producer(parent);
            require(distinct_producer->phase_binding()->states().size() == request.aggregate_expressions.size() &&
                distinct_producer->phase_binding()->group_input_ordinals().size() == groups.size(), "mixed key merge lost its Partial state");
            for (size_t i = 0; i < groups.size(); ++i)
                require(groups[i] == c::AttributeSeq(input).index_of(input[i]->expr_id()) &&
                    request.grouping_expressions[i]->semantic_equals(*input[i]) &&
                    request.required_child_distribution_expressions->at(i)->semantic_equals(*input[i]),
                    "mixed key merge changed its complete key tuple");
        }
    }
    require(phase != c::AggregateMode::PartialMerge || keys_only || distinct_role == NativeCountDistinctRole::GlobalKeys,
        "native state PartialMerge requires the actual mixed COUNT key producer");
    if (mixed) for (size_t i = 0; i + 1 < request.aggregate_expressions.size(); ++i)
        require(ordinary_count(request.aggregate_expressions[i]), "mixed PartialMerge supports native COUNT columns without FILTER only");
    const bool mixed_two_distinct = native_mixed_multi_count_distinct_phase(connection,request);
    if (!is_sort && phase == c::AggregateMode::Partial) {
        const auto producer = access.cast<const NativeAggregatePlanningRDD>(parent);
        const bool pure_multi = producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys &&
            producer->phase_binding()->states().empty() && input.size() == request.grouping_expressions.size() + request.aggregate_expressions.size() + 1 &&
            native_multi_count_distinct_filters(request.aggregate_expressions,input);
        if (mixed_two_distinct || pure_multi) {
            require(producer && producer->phase_binding()->distinct_role() == NativeCountDistinctRole::GlobalKeys,
                "multi-DISTINCT counters require their actual global key producer");
            for (size_t i = 0; i < request.grouping_expressions.size(); ++i)
                require(request.grouping_expressions[i]->fast_equals(*input[i]), "multi-DISTINCT counters changed their grouping tuple");
            validate_distinct_producer(NativeCountDistinctRole::GlobalKeys,producer->parent(),producer->phase_binding()->distinct_producer());
            multi_distinct_upper = true;
        }
    }
    const auto output=node.output();
    for(size_t i=0;i<request.aggregate_expressions.size();++i) {
        const auto &expression=request.aggregate_expressions[i];
        require(expression && (expression->mode()==phase || (mixed && i+1<request.aggregate_expressions.size() && expression->mode()==c::AggregateMode::PartialMerge)),
            "native aggregate RDD requires certified phase functions");
        if (expression->is_distinct()) {
            const auto args = expression->aggregate_function()->children();
            const auto key = args.size() == 1 ? access.cast<const c::AttributeReference>(args[0]) : e::PlanningBorrow<const c::AttributeReference>{};
            require(!is_sort && groups.size() <= 1 && !expression->filter() &&
                native_count_role(*expression->aggregate_function()) == NativeCountRole::Arguments && key && distinct_integer_key(*key),
                "DISTINCT phase requires one native COUNT column with at most one grouping key");
            for (const auto &group : request.grouping_expressions) {
                const auto attribute = access.cast<const c::AttributeReference>(group);
                require(attribute && distinct_integer_key(*attribute), "DISTINCT grouping requires INTEGER/BIGINT columns");
            }
            if (phase == c::AggregateMode::Partial) {
                require(!request.required_child_distribution_expressions && request.initial_input_buffer_offset == int32_t(groups.size() + 1) && input.size() == groups.size() + 1 + (mixed ? request.aggregate_expressions.size()-1 : 0) &&
                    same_key_reference(*key, *input[groups.size()]), "DISTINCT COUNT key input/offset differs");
                distinct_role = NativeCountDistinctRole::PartialCount;
                distinct_producer = access.cast<const NativeAggregatePlanningRDD>(parent);
                validate_distinct_producer(distinct_role, parent, distinct_producer);
                for (size_t i = 0; i < groups.size(); ++i)
                    require(groups[i] == i && same_key_reference(*request.grouping_expressions[i]->to_attribute(), *input[i]),
                        "DISTINCT COUNT grouping must retain the deduplicated key prefix");
            } else distinct_role = NativeCountDistinctRole::FinalCount;
        }
        const auto function=access.cast<const c::NativeAggregateFunction>(expression->aggregate_function());
        require(function && (!function->order_dependent() || mixed_two_distinct),"native aggregate RDD requires frozen order-independent native aggregate functions");
        const auto buffers=function->agg_buffer_attributes(), incoming=function->input_agg_buffer_attributes();
        require(buffers.size()==1 && incoming.size()==1,"native aggregate RDD requires one native state per function");
        auto state=qualify_native_aggregate_state(connection,*function);
        require(state && buffers[0]->data_type().EqualsIncludingCollation(state->state_type()) &&
            incoming[0]->data_type().EqualsIncludingCollation(state->state_type()),"native aggregate function buffer state identity differs");
        states.push_back(std::move(state));function_input_buffers.push_back(incoming[0]);
        if(phase==c::AggregateMode::Partial || phase==c::AggregateMode::PartialMerge) {
            const auto position=groups.size()+i;
            require(position<output.size() && output[position]->expr_id()==incoming[0]->expr_id() &&
                output[position]->fast_equals(*incoming[0]),"native Partial output does not preserve its exact input buffer occurrence");
            outputs.push_back(uint32_t(position));producer_buffers.push_back(output[position]);
            if (expression->mode() == c::AggregateMode::PartialMerge) {
                const auto source = mixed ? access.cast<const NativeAggregatePlanningRDD>(parent) : distinct_producer;
                const auto slot = size_t(request.initial_input_buffer_offset) + i;
                require(!expression->filter() && source && source->phase_binding()->states().size() == (mixed ? request.aggregate_expressions.size()-1 : request.aggregate_expressions.size()) &&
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
    if (distinct_role == NativeCountDistinctRole::FinalCount && request.aggregate_expressions.size() > 1) {
        require(groups.size() <= 1 && std::count_if(request.aggregate_expressions.begin(),request.aggregate_expressions.end(),
            [](const auto &call){return call->is_distinct();}) == 1, "mixed Final requires one DISTINCT occurrence");
        for (const auto &call : request.aggregate_expressions)
            require(!call->filter() && native_count_role(*call->aggregate_function()) != NativeCountRole::None,
                "mixed Final supports COUNT only");
    }
    if(phase==c::AggregateMode::Partial) {
        require(!request.required_child_distribution_expressions &&
            request.initial_input_buffer_offset==(distinct_role == NativeCountDistinctRole::PartialCount ? int32_t(groups.size() + 1) : 0) &&
            output.size()==groups.size()+states.size(),"native Partial requires original AggUtils state layout");
        for(size_t i=0;i<groups.size();++i)
            require(output[i]->fast_equals(*request.grouping_expressions[i]->to_attribute()),
                "native Partial output grouping identity differs");
    } else if (phase==c::AggregateMode::Final) {
        const auto shuffle_parent=ordering_only_input(parent);
        const auto shuffle=access.cast<const NativeShuffledPlanningRDD>(shuffle_parent);
        const auto partial=shuffle ? access.cast<const NativeAggregatePlanningRDD>(shuffle->parent()) :
            access.cast<const NativeAggregatePlanningRDD>(shuffle_parent);
        require(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial,
            "native Final requires its actual Partial producer");
        multi_distinct_upper = !is_sort && partial->phase_binding()->multi_distinct_count_upper();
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
            if(groups.empty() || (is_sort && access.cast<const c::SinglePartition>(shuffle->region()->output_partitioning()))) {
                require(access.cast<const c::SinglePartition>(shuffle->region()->output_partitioning()) &&
                    shuffle->get_num_partitions()==1 && !shuffle->hash_binding(),"native global Final requires actual Single Shuffle domain");
            } else {
                const auto hash=access.cast<const c::HashPartitioning>(shuffle->region()->output_partitioning());
                require(hash && shuffle->hash_binding() && shuffle->hash_binding()->input_ordinals()==groups,
                    "native grouped Final requires complete qualified Hash grouping occurrences");
                shuffle->hash_binding()->validate(*hash,partial->region()->output(),shuffle->input_schema());
                for(size_t i=0;i<groups.size();++i)
                    require(access.cast<const c::AttributeReference>(input[groups[i]]) &&
                        shuffle->hash_binding()->matches_key(i,*access.cast<const c::AttributeReference>(input[groups[i]])),
                        "native Final Hash key identity differs");
            }
        }
    }
    if (phase==c::AggregateMode::Complete) {
        require(is_sort && request.initial_input_buffer_offset>=0 &&
            request.required_child_distribution_expressions.has_value(),
            "native Complete requires the actual source Complete request");
        const auto partitioning=parent->region()->output_partitioning();
        if (access.cast<const c::SinglePartition>(partitioning))
            require(parent->get_num_partitions()==1,"native Complete Single metadata differs from actual partition domain");
        else {
            const auto hash=access.cast<const c::HashPartitioning>(partitioning);
            require(hash && hash->num_partitions()==parent->get_num_partitions() &&
                hash->expressions().size()==groups.size(),"native Complete requires actual complete Single/Hash grouping domain");
            for (size_t i=0;i<groups.size();++i) require(hash->expressions()[i]->semantic_equals(*request.grouping_expressions[i]),
                "native Complete Hash grouping identity differs");
        }
    }
    revalidate_prepared(connection, node, actual, states, function_input_buffers);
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
        std::move(stored_states), access.member(local_partial), distinct_role, access.member(distinct_producer), multi_distinct_upper}};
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
void NativeAggregatePhaseBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeAggregatePhaseBinding::validate(const e::aggregate::HashAggregateExec &node,
        const e::SparkPlan::Attributes &input, const Schema &schema) const {
    require(!is_sort_aggregate(), "native Hash aggregate has a Sort phase certificate"); validate_actual(node, input, schema);
}
void NativeAggregatePhaseBinding::validate(const e::aggregate::SortAggregateExec &node,
        const e::SparkPlan::Attributes &input, const Schema &schema) const {
    require(is_sort_aggregate(), "native Sort aggregate has a Hash phase certificate"); validate_actual(node, input, schema);
}
void NativeAggregatePhaseBinding::validate_actual(const e::SparkPlan &node,
        const e::SparkPlan::Attributes &current_input, const Schema &schema) const {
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
    validate_distinct_producer(distinct_role(), layout->owner(), distinct_producer());
    if (is_sort_aggregate()) require(c::SortOrder::ordering_satisfies(node.children()[0]->output_ordering(), required_input_ordering()),
        "native SortAggregate input ordering changed after qualification");
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection, const e::aggregate::HashAggregateExec &node) const {
    require(!is_sort_aggregate(), "native Hash aggregate has a Sort phase certificate"); revalidate_actual(connection, node);
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection, const e::aggregate::SortAggregateExec &node) const {
    require(is_sort_aggregate(), "native Sort aggregate has a Hash phase certificate"); revalidate_actual(connection, node);
}
void NativeAggregatePhaseBinding::revalidate_actual(d::Connection &connection, const e::SparkPlan &node) const {
    validate_actual(node, input(), std::get<6>(fields_.get<0>()).get());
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
void direct_orders(const c::SortOrder::Ordering &orders, const e::SparkPlan::Attributes &input) {
    const c::AttributeSeq attributes(input);
    for (const auto &order : orders) {
        require(bool(order) && order->same_order_expressions().empty(),
            "native Window requires ordinary direct ordering keys");
        const auto reference=c::CurrentAccess::get().cast<const c::AttributeReference>(order->child());
        const auto ordinal=reference?attributes.index_of(reference->expr_id()):-1;
        // FinishAnalysis removes SubqueryAlias without rewriting bound key qualifiers.
        // Spark BindReferences resolves the actual ordinal by ExprId, not qualifier.
        require(reference && ordinal>=0 && reference->data_type().EqualsIncludingCollation(input[size_t(ordinal)]->data_type()) &&
            reference->metadata()==input[size_t(ordinal)]->metadata() &&
            c::same_type_annotations(reference->type_annotations(),input[size_t(ordinal)]->type_annotations()) &&
            (reference->nullable() || !input[size_t(ordinal)]->nullable()),
            "native Window ordering lost its actual input attribute occurrence");
    }
}
void metadata(const e::window::WindowExec &node) {
    auto access=e::CurrentAccess::get();
    require(!node.window_expressions().empty() && !node.order_spec().empty(),
        "native Window first profile requires ordered ranking");
    require(node.child() && !node.child()->output().empty() &&
        (node.partition_spec().empty()?bool(access.cast<const c::SinglePartition>(node.child()->output_partitioning())):
            bool(access.cast<const c::HashPartitioning>(node.child()->output_partitioning()))) &&
        e::exchange::ValidateRequirements::validate_node(node),
        node.partition_spec().empty()?"native Window requires its actual complete Single input and ordering":
            "native Window requires its actual complete Hash input and ordering");
    const auto input=node.child()->output();
    std::vector<c::ExprId> ids;
    for (const auto &attribute : input) {
        require(attribute && std::find(ids.begin(),ids.end(),attribute->expr_id())==ids.end(),
            "native Window first profile requires distinct actual input identities");
        ids.push_back(attribute->expr_id());
    }
    const c::AttributeSeq attributes(input);
    for(const auto &key:node.partition_spec()) {
        const auto attribute=c::CurrentAccess::get().cast<const c::AttributeReference>(key);
        const auto ordinal=attribute?attributes.index_of(attribute->expr_id()):-1;
        // FinishAnalysis may remove the source qualifier while retaining the
        // bound partition reference. Match the actual ExprId ordinal, preserving
        // name/type/metadata/annotations and conservative input nullability.
        require(attribute && ordinal>=0 && (attribute->nullable() || !input[size_t(ordinal)]->nullable()) &&
            attribute->with_qualifier({})->with_nullability(input[size_t(ordinal)]->nullable())->fast_equals(
                *input[size_t(ordinal)]->with_qualifier({})),
            "native Window partition requires its exact direct input attribute");
    }
    direct_orders(node.order_spec(),input);
    direct_orders(node.output_ordering(),input);
    for (const auto &named : node.window_expressions()) {
        const auto alias=c::CurrentAccess::get().cast<const c::Alias>(named);
        const auto expression=c::CurrentAccess::get().cast<const c::WindowExpression>(alias ? alias->child() : c::Expression::Ptr{});
        const auto function=c::CurrentAccess::get().cast<const c::RankingWindowFunction>(expression ? expression->window_function() : c::Expression::Ptr{});
        require(alias && expression && expression->resolved() && function && function->binding_matches_input() &&
            function->data_type()==d::LogicalType::BIGINT && !function->nullable(),
            "native Window requires an actual native-bound ranking Alias");
        require(expression->window_spec()->partition_spec().size()==node.partition_spec().size() &&
            expression->window_spec()->order_spec().size()==node.order_spec().size(),
            "native Window expression specification differs from its actual operator");
        for(size_t i=0;i<node.partition_spec().size();++i)
            require(expression->window_spec()->partition_spec()[i]->fast_equals(*node.partition_spec()[i]),
                "native Window expression PARTITION differs from its actual operator");
        for (size_t i=0;i<node.order_spec().size();++i)
            require(expression->window_spec()->order_spec()[i]->fast_equals(*node.order_spec()[i]),
                "native Window expression ORDER differs from its actual operator");
        const auto frame=c::CurrentAccess::get().cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        require(frame && frame->frame_type()==c::RowFrame &&
            access.cast<const c::UnboundedPreceding>(frame->lower()) &&
            access.cast<const c::CurrentRow>(frame->upper()),
            "native Window first profile requires the analyzed ranking ROWS frame");
        require(std::find(ids.begin(),ids.end(),alias->expr_id())==ids.end(),
            "native Window result identity shadows an actual input/result");
        ids.push_back(alias->expr_id());
    }
}
NativeHashShuffleBinding::Ptr window_parent_scope(const e::window::WindowExec &node, const NativeBatchPlanningRDD &parent) {
    metadata(node);
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        parent.get_num_partitions()>0 && parent.partitions()->size()==size_t(parent.get_num_partitions()),
        "native Window differs from its actual complete parent domain");
    if (const auto candidate=dynamic_cast<const NativeWindowGroupLimitPlanningRDD *>(&parent)) {
        candidate->validate();
        const auto final=candidate->actual();
        require(final->mode()==e::window::WindowGroupLimitMode::Final && node.partition_spec().size()==1 &&
            final->partition_spec()[0]->fast_equals(*node.partition_spec()[0]) &&
            final->order_spec().size()==node.order_spec().size(),
            "native Window requires its matching complete WindowGroupLimit Final");
        for(size_t i=0;i<node.order_spec().size();++i)
            require(final->order_spec()[i]->fast_equals(*node.order_spec()[i]),
                "native Window ORDER differs from WindowGroupLimit Final");
        return candidate->hash_reader()->hash_binding();
    }
    const auto sorted=dynamic_cast<const NativeNarrowPlanningRDD *>(&parent);
    const auto sort=c::CurrentAccess::get().cast<const e::SortExec>(parent.region());
    require(sorted && sort && sorted->sort_binding() && !sorted->limit_binding(),
        "native Window first profile requires its actual qualified Sort parent");
    sorted->sort_binding()->validate(*sort,sorted->parent()->region()->output(),native_rdd_task_output_schema(*sorted->parent()));
    const auto shuffle=c::CurrentAccess::get().cast<const NativeShuffledPlanningRDD>(sorted->parent());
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
    if(node.partition_spec().empty()) {
        require(c::CurrentAccess::get().cast<const c::SinglePartition>(exchange->output_partitioning()) &&
            parts->size()==1 && !shuffle->hash_binding(),
            "native Window global ranking requires original Single Shuffle");
    } else {
        const auto hash=c::CurrentAccess::get().cast<const c::HashPartitioning>(exchange->output_partitioning());
        const auto binding=shuffle->hash_binding();
        require(hash && binding && size_t(hash->num_partitions())==parts->size() &&
            dynamic_cast<const rdd::PartitionIdPassthrough *>(shuffle->dependency()->partitioner().get()),
            "native Window partitioned ranking requires original Hash Shuffle");
        binding->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
        require(binding->input_ordinals().size()==node.partition_spec().size(),
            "native Window requires exact complete ordered Hash partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i) {
            const auto key=c::CurrentAccess::get().cast<const c::AttributeReference>(node.partition_spec()[i]);
            require(key && key->expr_id()==binding->key_expr_ids()[i] && binding->matches_key(i,*key),
                "native Window partition key differs from exact Hash input occurrence");
        }
    }
    e::PlanningBorrow<const NativeBatchPlanningRDD> source=shuffle->parent();
    while (const auto narrow=c::CurrentAccess::get().cast<const NativeNarrowPlanningRDD>(source)) {
        const auto pp=narrow->region();
        require((::lemo::is_native_projection(pp) || c::CurrentAccess::get().cast<const e::FilterExec>(pp)) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Window first input requires fixed-source Project/Filter");
        for (const auto &expression : pp->expressions())
            require(expression && expression->deterministic(),"native Window input requires deterministic Project/Filter");
        const auto actual_parent=narrow->parent();
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(narrow->context()==parent.context() && narrow->services()==parent.services() &&
            actual_parent->context()==parent.context() && actual_parent->services()==parent.services() &&
            pp->children().size()==1 && pp->children()[0]->fast_equals(*actual_parent->region()) &&
            same_attributes(pp->children()[0]->output(),actual_parent->region()->output()) &&
            dependency && dependency->rdd()==actual_parent->native_core() && *narrow->partitions()==*actual_parent->partitions(),
            "native Window input mixes actual child/domain/context/services");
        for(size_t i=0;i<narrow->partitions()->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Window input changed its actual fixed-source partition index");
        source=actual_parent;
    }
    require(c::CurrentAccess::get().cast<const NativeDataSourcePlanningRDD>(source) && source->get_num_partitions()>0 &&
        source->context()==parent.context() && source->services()==parent.services(),
        "native Window first input requires its actual positive fixed-source domain");
    return shuffle->hash_binding();
}
} // namespace

NativeWindowBinding::GCArgs NativeWindowBinding::prepare(e::PlanningOwnerAccess &access, d::Connection &connection,
        e::PlanningBorrow<const e::window::WindowExec> node, e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    auto actual = access.cast<const e::window::WindowExec>(node->clone());
    auto layout = native_rdd_output_layout(parent);
    auto hash = window_parent_scope(*node, *parent);
    validate_prepared(*node, actual, layout, hash, *parent);
    revalidate_prepared(connection, *node, actual, layout, hash);
    return {{access.member(actual), access.member(layout), access.member(hash)}};
}
NativeWindowBinding::NativeWindowBinding(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
e::PlanningBorrow<const e::window::WindowExec> NativeWindowBinding::actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
NativeRDDOutputLayout::Ptr NativeWindowBinding::input_layout() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
NativeHashShuffleBinding::Ptr NativeWindowBinding::hash_binding() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
void NativeWindowBinding::Trace(cppgc::Visitor *visitor) const { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
void NativeWindowBinding::validate(const e::window::WindowExec &node, const NativeBatchPlanningRDD &parent) const {
    validate_prepared(node, actual(), input_layout(), hash_binding(), parent);
}
void NativeWindowBinding::validate_prepared(const e::window::WindowExec &node,
        e::PlanningBorrow<const e::window::WindowExec> actual, NativeRDDOutputLayout::Ptr layout,
        NativeHashShuffleBinding::Ptr hash, const NativeBatchPlanningRDD &parent) {
    require(actual && layout->owner() == parent.self() && node.fast_equals(*actual),
        "native Window immutable actual plan/parent differs");
    require(window_parent_scope(node, parent) == hash, "native Window Hash binding differs from its actual immutable owner");
    layout->validate(parent, native_rdd_task_output_schema(parent));
}
void NativeWindowBinding::revalidate(d::Connection &connection, const e::window::WindowExec &node) const {
    revalidate_prepared(connection, node, actual(), input_layout(), hash_binding());
}
void NativeWindowBinding::revalidate_prepared(d::Connection &connection, const e::window::WindowExec &node,
        e::PlanningBorrow<const e::window::WindowExec> actual, NativeRDDOutputLayout::Ptr layout,
        NativeHashShuffleBinding::Ptr hash) {
    validate_prepared(node, actual, layout, hash, *layout->owner());
    auto access = e::CurrentAccess::get();
    const auto sorted = access.cast<const NativeNarrowPlanningRDD>(layout->owner());
    sorted->sort_binding()->revalidate(connection, *access.cast<const e::SortExec>(node.child()));
    const c::AttributeSeq input(node.child()->output());
    for (const auto &named : node.window_expressions()) {
        const auto alias = access.cast<const c::Alias>(named);
        const auto expression = access.cast<const c::WindowExpression>(alias->child());
        (void)compile_native_ranking_window_expression(connection, *expression, input);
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
    (void)take_ordered_ordinals(node);
    require_take_ordered_child(node, parent);
    require(parent.get_num_partitions() >= 0, "native TakeOrdered requires its actual partition domain");
}
void NativeWindowBinding::validate_source(const execution::window::WindowExec &node, const NativeBatchPlanningRDD &parent) {
    (void)window_parent_scope(node, parent);
}
} // namespace lemo
