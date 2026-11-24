#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/spark_task/native_window_rdd.hpp"
#include "cspark/spark_task/scan.hpp"
#include "cspark/spark_task/range.hpp"
#include "cspark/spark_task/local_table_scan.hpp"
#include "cspark/native_planning/catalyst_local_relation.hpp"
#include "cspark/spark_task/input.hpp"
#include "cspark/native_planning/state.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/distribution.hpp"
#include "cspark/duckdb/semantic.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/task_backend/native_iterator.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/rdd/dependency.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include <unordered_set>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include "cspark/native_planning/hash_contract.hpp"
#include "cspark/duckdb/types.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include <limits>
#include <numeric>

namespace cspark {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
std::vector<e::SparkPlan::Ptr> find_input_boundaries(const e::SparkPlan::Ptr &root) {
    require(bool(root), "native RDD requires a detached physical region");
    std::vector<e::SparkPlan::Ptr> result;
    const auto visit = [&](const auto &self, const e::SparkPlan::Ptr &node) -> void {
        if (std::dynamic_pointer_cast<const e::LocalTableScanExec>(node) || std::dynamic_pointer_cast<const e::RangeExec>(node)) {
            require(node->children().empty(), "native LocalTableScan must remain a leaf");return;
        }
        if (std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(node) ||
            std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(node)) { result.push_back(node); return; }
        if(const auto union_node=std::dynamic_pointer_cast<const e::UnionExec>(node)) {
            require(union_node->children().size()>=2,"native Union requires multiple actual physical children");
            for(const auto &child:union_node->children())self(self,child);
            return;
        }
        const auto aggregate=std::dynamic_pointer_cast<const e::aggregate::HashAggregateExec>(node);
        const auto sort_aggregate=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(node);
        const auto join = std::dynamic_pointer_cast<const e::joins::ShuffledHashJoinExec>(node);
        require(bool(aggregate) || bool(sort_aggregate) || bool(std::dynamic_pointer_cast<const e::window::WindowExec>(node)) || bool(std::dynamic_pointer_cast<const e::CoalesceExec>(node)) || bool(std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(node)) || bool(std::dynamic_pointer_cast<const e::CollectLimitExec>(node)) || bool(std::dynamic_pointer_cast<const e::BaseLimitExec>(node)) || bool(std::dynamic_pointer_cast<const e::ProjectExec>(node)) || bool(std::dynamic_pointer_cast<const e::FilterExec>(node)) || bool(std::dynamic_pointer_cast<const e::SortExec>(node)) ||
            (join && dynamic_cast<const c::Inner *>(join->join_type().get()) && !join->is_skew_join()),
            "native RDD supports only prepared Scan/Project/Filter/Sort/Window/HashAggregate/Inner ShuffledHashJoin regions");
        require(node->children().size() == (join ? 2U : 1U), "native physical region arity differs");
        for (const auto &child : node->children()) self(self,child);
    };
    visit(visit,root);return result;
}
rdd::RDDNode::Dependencies parent_dependency(const std::shared_ptr<NativeBatchRDD> &parent) {
    require(bool(parent), "native narrow RDD requires its real parent");
    return {std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(parent)};
}
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
void qualify_coalesce_input(const e::CoalesceExec &node,const std::shared_ptr<NativeBatchRDD> &parent,
        const std::shared_ptr<const NativeRDDPlanningServices> &services,const std::shared_ptr<SparkContext> &context) {
    require(node.num_partitions()>0,"native Coalesce requires a positive requested partition count");
    require(parent && parent->services()==services && parent->context()==context && !parent->partitioner(),
        "native Coalesce parent belongs to another query or has a partitioner");
    require(node.children().size()==1 && node.child()->fast_equals(*parent->region()) &&
        same_attributes(node.child()->output(),parent->region()->output()) &&
        same_attributes(node.output(),parent->region()->output()) && !node.output().empty() &&
        node.output_ordering().empty(),"native Coalesce requires its actual nonzero-output physical child");
    if(node.num_partitions()==1) require(bool(std::dynamic_pointer_cast<const c::SinglePartition>(node.output_partitioning())),
        "native Coalesce lost its requested SinglePartition");
    else {
        const auto unknown=std::dynamic_pointer_cast<const c::UnknownPartitioning>(node.output_partitioning());
        require(unknown && unknown->num_partitions()==node.num_partitions(),"native Coalesce lost its requested unknown partitioning");
    }
    const auto parts=parent->partitions();
    require(!parts->empty() && parts->size()<=size_t(INT32_MAX),"native Coalesce zero-partition parent is not yet supported");
    const NativeBatchRDD *leaf=parent.get();
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(leaf)) {
        require(bool(std::dynamic_pointer_cast<const e::ProjectExec>(narrow->region())) ||
            bool(std::dynamic_pointer_cast<const e::FilterExec>(narrow->region())),
            "native Coalesce supports actual fixed-source Project/Filter parents only");
        for(const auto &expression:narrow->region()->expressions())require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter parents");
        const auto deps=narrow->dependencies();
        require(deps->size()==1 && bool(std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front())) &&
            deps->front()->rdd_node()==narrow->parent() && narrow->services()==services && narrow->context()==context &&
            *narrow->partitions()==*narrow->parent()->partitions(),"native Coalesce Project/Filter lost its actual narrow partition domain");
        leaf=narrow->parent().get();
    }
    require(dynamic_cast<const NativeDataSourceRDD *>(leaf) && leaf->services()==services && leaf->context()==context &&
        *leaf->partitions()==*parts,"native Coalesce supports its actual fixed-source partition domain only");
    for(size_t i=0;i<parts->size();++i) {
        require(parts->at(i) && parts->at(i)->index()==int32_t(i),"native Coalesce requires actual contiguous parent partitions");
        require(parent->preferred_locations(*parts->at(i)).empty() && leaf->preferred_locations(*parts->at(i)).empty(),"native Coalesce locality policy is not yet qualified");
    }
    const auto layout=native_rdd_output_layout(*parent);layout.validate(*parent,native_rdd_task_output_schema(*parent));
    require(same_attributes(layout.business_attributes(),node.output()) && !layout.row_carrier_ordinal(),
        "native Coalesce requires the actual complete nonzero business output");
}
class NativeCoalescedDependency final : public rdd::NarrowDependency<d::DataChunk> {
public:
    NativeCoalescedDependency(std::shared_ptr<NativeBatchRDD> parent,const NativePartitionCoalescer::Groups &groups)
        : rdd::NarrowDependency<d::DataChunk>(std::move(parent)) {
        for(const auto &group:groups) {
            std::vector<int32_t> indices;
            for(const auto &part:group) { require(bool(part),"native Coalesce dependency has a null parent");indices.push_back(part->index()); }
            groups_.push_back(std::move(indices));
        }
    }
    std::vector<int32_t> get_parents(int32_t index) const override {
        return index<0 || size_t(index)>=groups_.size()?std::vector<int32_t>{}:groups_[size_t(index)];
    }
private:
    std::vector<std::vector<int32_t>> groups_;
};
void qualify_union_inputs(const e::UnionExec &node,const std::vector<std::shared_ptr<NativeBatchRDD>> &parents,
        const std::shared_ptr<const NativeRDDPlanningServices> &services,const std::shared_ptr<SparkContext> &context) {
    require(parents.size()>=2 && parents.size()<=128 && node.children().size()==parents.size(),
        "native Union requires 2..128 actual parent occurrences");
    const auto output=node.output();
    require(!output.empty() && output.size()<=10000 && node.output_ordering().empty() &&
        bool(std::dynamic_pointer_cast<const c::UnknownPartitioning>(node.output_partitioning())),
        "native Union requires its nonzero business/unknown-partitioning output");
    std::vector<bool> nullable(output.size(),false);
    int64_t count=0;
    for(size_t side=0;side<parents.size();++side) {
        const auto &parent=parents[side];
        require(parent && parent->services()==services && parent->context()==context && !parent->partitioner(),
            "native Union parent belongs to another query or has a partitioner");
        require(node.children()[side]->fast_equals(*parent->region()) &&
            same_attributes(node.children()[side]->output(),parent->region()->output()),
            "native Union parent differs from its actual physical child occurrence");
        const NativeBatchRDD *leaf=parent.get();
        while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(leaf)) {
            require(bool(std::dynamic_pointer_cast<const e::ProjectExec>(narrow->region())) ||
                bool(std::dynamic_pointer_cast<const e::FilterExec>(narrow->region())),
                "native Union supports actual fixed-source Project/Filter branches only");
            for(const auto &expression:narrow->region()->expressions())
                require(expression && expression->deterministic(),
                    "native Union requires deterministic Project/Filter branches");
            const auto dependencies=narrow->dependencies();
            require(dependencies->size()==1 &&
                bool(std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front())) &&
                dependencies->front()->rdd_node()==narrow->parent() &&
                narrow->services()==services && narrow->context()==context,
                "native Union Project/Filter branch lost its actual narrow dependency");
            leaf=narrow->parent().get();
        }
        require(dynamic_cast<const NativeDataSourceRDD *>(leaf),
            "native Union supports actual fixed-source Project/Filter branches only");
        const auto attributes=parent->region()->output();
        const auto layout=native_rdd_output_layout(*parent);
        layout.validate(*parent,native_rdd_task_output_schema(*parent));
        require(attributes.size()==output.size() && same_attributes(layout.business_attributes(),attributes) &&
            !layout.row_carrier_ordinal(),"native Union requires each actual complete business output");
        for(size_t i=0;i<output.size();++i) {
            require(attributes[i] && output[i] && attributes[i]->resolved() && output[i]->resolved() &&
                attributes[i]->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
                c::same_type_annotations(attributes[i]->type_annotations(),output[i]->type_annotations()),
                "native Union requires exact aligned native types/annotations without implicit casts");
            nullable[i]=nullable[i] || attributes[i]->nullable();
        }
        const auto partitions=parent->partitions();
        require(!partitions->empty() && partitions->size()<=size_t(INT32_MAX),
            "native Union zero-partition parent is not yet supported");
        for(size_t i=0;i<partitions->size();++i)
            require(partitions->at(i) && partitions->at(i)->index()==int32_t(i),
                "native Union requires each actual contiguous parent partition domain");
        count+=int64_t(partitions->size());
        require(count<=INT32_MAX,"native Union partition domain exceeds its signed index contract");
    }
    const auto first=parents.front()->region()->output();
    for(size_t i=0;i<output.size();++i)
        require(output[i]->nullable()==nullable[i] &&
            output[i]->fast_equals(*first[i]->with_nullability(nullable[i])),
            "native Union output differs from actual first-side identity/nullable merge");
}
rdd::RDDNode::Dependencies union_dependencies(const std::vector<std::shared_ptr<NativeBatchRDD>> &parents) {
    rdd::RDDNode::Dependencies result;int64_t offset=0;
    for(const auto &parent:parents) {
        require(bool(parent),"native Union requires its real parent");
        const auto size=parent->get_num_partitions();
        require(size>0 && offset+size<=INT32_MAX,"native Union partition range is empty or overflows");
        result.push_back(std::make_shared<rdd::RangeDependency<d::DataChunk>>(parent,0,int32_t(offset),size));
        offset+=size;
    }
    return result;
}
void qualify_take_ordered_final_output(const NativeTakeOrderedRDD &rdd) {
    const auto actual=std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    require(actual && rdd.phase_binding() && rdd.phase_binding()->scope()==NativeTakeOrderedScope::Final,
        "native TopK computed output requires its actual Final phase");
    rdd.phase_binding()->validate(*actual,*rdd.parent());
    const auto layout=native_rdd_output_layout(rdd);
    layout.validate(rdd,native_rdd_task_output_schema(rdd));
    require(same_attributes(layout.business_attributes(),actual->output()),
        "native TopK Final output differs from its actual physical output");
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
        const auto key=std::dynamic_pointer_cast<const c::AttributeReference>(expression);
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
    for (const auto &key:partitioning.expressions()) ids.push_back(std::dynamic_pointer_cast<const c::AttributeReference>(key)->expr_id());
    return ids;
}
native_physical::NativeHashContract hash_contract(const e::SparkPlan::Attributes &input,const std::vector<uint32_t> &ordinals) {
    std::vector<d::LogicalType> types;
    for (auto ordinal:ordinals) types.push_back(input.at(ordinal)->data_type());
    return native_physical::NativeHashContract(std::move(types));
}
std::vector<std::shared_ptr<const e::ShufflePartitionSpec>> ordinary_specs(int32_t count) {
    require(count>0 && count<=4096,"native Shuffle reducer count outside physical contract");
    std::vector<std::shared_ptr<const e::ShufflePartitionSpec>> specs;
    for (int32_t i=0;i<count;++i) specs.push_back(std::make_shared<e::CoalescedPartitionSpec>(i,i+1));
    return specs;
}
std::vector<int32_t> ordinary_starts(size_t count) {
    std::vector<int32_t> starts(count);std::iota(starts.begin(),starts.end(),0);return starts;
}
using Correspondence = std::vector<NativeRDDTaskInput>;
std::shared_ptr<const NativeBatchRDD> shared_owner(const NativeBatchRDD &rdd) {
    auto owner=std::dynamic_pointer_cast<const NativeBatchRDD>(rdd.shared_from_this());
    require(bool(owner), "native compilation requires the actual shared RDD owner");return owner;
}
void collect_correspondence(const std::shared_ptr<const NativeBatchRDD> &rdd, const e::SparkPlan::Ptr &node,
        Correspondence &result, bool leaves_only) {
    require(rdd && node && node->fast_equals(*rdd->region()) && same_attributes(node->output(),rdd->region()->output()),
        "native region boundary does not match its actual RDD/physical child identity");
    if (!leaves_only) result.push_back({node,rdd});
    if(const auto coalesced=dynamic_cast<const NativeCoalescedRDD *>(rdd.get())) {
        require(node->children().size()==1,"native Coalesce physical child arity differs");
        collect_correspondence(coalesced->parent(),node->children()[0],result,leaves_only);return;
    }
    if(const auto union_rdd=dynamic_cast<const NativeUnionRDD *>(rdd.get())) {
        require(node->children().size()==union_rdd->parents().size(),"native Union physical child arity differs");
        for(size_t i=0;i<union_rdd->parents().size();++i)
            collect_correspondence(union_rdd->parents()[i],node->children()[i],result,leaves_only);
        return;
    }
    if (const auto window=dynamic_cast<const NativeWindowRDD *>(rdd.get())) {
        window->validate();
        if(window->window_binding()->hash_binding())
            collect_correspondence(window->parent(),node->children().at(0),result,leaves_only);
        else result.push_back({node->children().at(0),window->parent()});
        return;
    }
    if (const auto topk=dynamic_cast<const NativeTakeOrderedRDD *>(rdd.get())) {
        result.push_back({node->children().at(0),topk->parent()});return;
    }
    if (const auto collect=dynamic_cast<const NativeCollectLimitRDD *>(rdd.get())) {
        result.push_back({node->children().at(0),collect->parent()});return;
    }
    if (dynamic_cast<const NativeLocalTableRDD *>(rdd.get()) || dynamic_cast<const NativeRangeRDD *>(rdd.get())) return;
    if (dynamic_cast<const NativeDataSourceRDD *>(rdd.get()) || dynamic_cast<const NativeShuffledRDD *>(rdd.get())) {
        if (leaves_only) result.push_back({node,rdd});return;
    }
    if (const auto *aggregate=dynamic_cast<const NativeAggregateRDD *>(rdd.get())) {
        require(node->children().size()==1,"native aggregate physical child arity differs");
        collect_correspondence(aggregate->parent(),node->children()[0],result,leaves_only);return;
    }
    if (const auto *narrow=dynamic_cast<const NativeNarrowRDD *>(rdd.get())) {
        require(node->children().size()==1,"native narrow physical child arity differs");
        collect_correspondence(narrow->parent(),node->children()[0],result,leaves_only);return;
    }
    if (const auto *join=dynamic_cast<const NativeJoinRDD *>(rdd.get())) {
        require(node->children().size()==2,"native Join physical child arity differs");
        collect_correspondence(join->left(),node->children()[0],result,leaves_only);
        collect_correspondence(join->right(),node->children()[1],result,leaves_only);return;
    }
    throw std::invalid_argument("native region contains an unknown RDD role");
}
void qualify_join(const e::joins::ShuffledHashJoinExec &join,
        const std::shared_ptr<NativeShuffledRDD> &left, const std::shared_ptr<NativeShuffledRDD> &right) {
    require(left && right && left->context()==right->context() && left->services()==right->services(),
        "native Join requires its actual same-query shuffled parents");
    require(dynamic_cast<const c::Inner *>(join.join_type().get()) && !join.is_skew_join(),
        "native Join RDD currently requires ordinary Inner ShuffledHashJoin");
    require(join.left()->fast_equals(*left->region()) && join.right()->fast_equals(*right->region()) &&
        same_attributes(join.left()->output(),left->region()->output()) && same_attributes(join.right()->output(),right->region()->output()),
        "native Join parents differ from its actual physical children");
    require(e::exchange::ValidateRequirements::validate_node(join), "native Join has unmet physical requirements");
    require(left->hash_binding() && right->hash_binding() &&
        left->hash_binding()->hash().equals(right->hash_binding()->hash()),
        "native Join requires the same qualified native Hash family on both inputs");
    const auto validate_side = [&](const std::shared_ptr<NativeShuffledRDD> &shuffle,const e::SparkPlan::Expressions &keys) {
        const auto physical=std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(shuffle->region());
        const auto hash=physical ? std::dynamic_pointer_cast<const c::HashPartitioning>(physical->output_partitioning()) : nullptr;
        require(hash && shuffle->hash_binding(), "native Join requires its real Hash Exchange");
        shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
        shuffle->handle()->validate(shuffle->dependency());
        require(dynamic_cast<const rdd::PartitionIdPassthrough *>(shuffle->dependency()->partitioner().get()) &&
            shuffle->handle()->num_partitions()==hash->num_partitions(), "native Join Shuffle declaration differs from Hash partitioner");
        require(keys.size()==shuffle->hash_binding()->key_expr_ids().size(), "native Join requires exact complete ordered Hash key pairs");
        for (size_t i=0;i<keys.size();++i) {
            const auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(keys[i]);
            require(attribute && attribute->expr_id()==shuffle->hash_binding()->key_expr_ids()[i] &&
                shuffle->hash_binding()->matches_key(i,*attribute),
                "native Join key differs from its exact Hash input occurrence");
        }
        const auto parts=shuffle->partitions();
        require(parts->size()==size_t(hash->num_partitions()) && parts->size()==shuffle->partition_specs().size(),
            "native Join requires the complete ordinary reducer domain");
        for(size_t i=0;i<parts->size();++i) {
            const auto part=std::dynamic_pointer_cast<const NativeShuffledRDDPartition>(parts->at(i));
            const auto spec=part ? std::dynamic_pointer_cast<const e::CoalescedPartitionSpec>(part->spec()) : nullptr;
            require(part && spec && part->spec()==shuffle->partition_specs()[i] && part->index()==int32_t(i) &&
                spec->start_reducer_index==int32_t(i) && spec->end_reducer_index==int32_t(i+1),
                "native Join requires matching ordinary bucket indices");
        }
    };
    validate_side(left,join.left_keys());validate_side(right,join.right_keys());
    require(left->get_num_partitions()==right->get_num_partitions(), "native Join cannot zip unequal partition counts");
}
c::SortOrder::Ordering bind_sort_orders(d::Connection &connection, const e::SortExec &sort) {
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(sort.child()->output()));
    c::SortOrder::Ordering result;
    for(const auto &key:sort.sort_order()) {
        const auto qualified=key->native_binding()?key:compiler.bind_order(key);
        auto compiled=compiler.compile_order(*qualified);
        if (const auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(key->child())) {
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
        const auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(key->child());
        if(!attribute) { result.push_back({});continue; }
        const auto position=attributes.index_of(attribute->expr_id());
        require(position>=0 && same_key_reference(*attribute,*sort.child()->output()[size_t(position)]),
            "native Sort key differs from actual child occurrence");
        result.push_back(uint32_t(position));
    }
    return result;
}
// Typed ownership only: this neither selects inputs nor owns Task state.
struct InputLifetime {
    std::shared_ptr<const NativeRDDTaskServices> services;
    std::shared_ptr<const NativeFixedInput> input;
    std::unique_ptr<NativeRDDInputLease> lease;
};
// Declaration order is intentional: destroy/close the native stream before
// releasing its input lease. A bind closure is not a lifetime owner.
class LeasedNativeTaskIterator final : public Iterator<d::DataChunk> {
public:
    LeasedNativeTaskIterator(std::shared_ptr<InputLifetime> lifetime,
            std::shared_ptr<task_backend::NativeTaskIterator> inner)
        : lifetime_(std::move(lifetime)), inner_(std::move(inner)) {}
    bool has_next() override { return inner_->has_next(); }
    std::shared_ptr<d::DataChunk> next() override { return inner_->next(); }
private:
    const std::shared_ptr<InputLifetime> lifetime_;
    const std::shared_ptr<task_backend::NativeTaskIterator> inner_;
};
}
NativeBatchRDD::NativeBatchRDD(std::shared_ptr<SparkContext> context, Dependencies dependencies,
        e::SparkPlan::Ptr detached, std::shared_ptr<const NativeRDDPlanningServices> services)
    : rdd::RDD<d::DataChunk>(std::move(context), std::move(dependencies)), region_(std::move(detached)),
      boundaries_(find_input_boundaries(region_)), services_(std::move(services)) {
    require(bool(services_), "native RDD requires its real planning services");
}
const e::SparkPlan::Ptr &NativeBatchRDD::input_boundary() const {
    if(boundaries_.size()!=1)throw std::logic_error("multi-input native region has no singular input boundary");
    return boundaries_.front();
}
std::vector<NativeRDDTaskInput> NativeBatchRDD::task_inputs() const {
    Correspondence result;collect_correspondence(shared_owner(*this),region_,result,true);return result;
}
std::shared_ptr<const e::datasources::v2::BatchScanExec> NativeBatchRDD::scan_boundary() const {
    auto scan = std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(input_boundary());
    if (!scan) throw std::logic_error("Shuffle boundary has no Scan boundary");
    return scan;
}
namespace {
std::shared_ptr<const NativeLocalRelationData> qualified_local_data(const std::shared_ptr<const e::LocalTableScanExec> &scan) {
    require(scan && !scan->get_stream(), "native LocalTableScan requires a batch leaf");
    require(!scan->output().empty(), "native LocalTableScan zero-column leaf is not supported");
    require(scan->rows() && scan->row_count()>0, "native LocalTableScan empty/zero-partition domain is not supported");
    const auto data=native_local_relation_data(*scan->rows());
    const auto parallelism=scan->leaf_node_default_parallelism();
    require(parallelism && *parallelism>0, "native LocalTableScan requires query-owned leafNodeDefaultParallelism");
    require(std::min<uint64_t>(data->row_count(),uint64_t(*parallelism))==1,
        "native LocalTableScan multiple slices are not yet supported");
    require(data->types().size()==scan->output().size() && data->row_count()==scan->row_count(),
        "native LocalTableScan collection schema/cardinality differs");
    require(data->types().size()<=10000 && data->row_count()<=10000/data->types().size(),
        "native LocalTableScan collection exceeds native fragment cell budget");
    const auto output=scan->output();
    std::vector<size_t> nonnull;
    for(size_t i=0;i<output.size();++i) {
        const auto annotations=output[i]->type_annotations();
        require(!annotations || (annotations->data_type().EqualsIncludingCollation(output[i]->data_type()) &&
            annotations->fields().empty() && annotations->children().empty() && !annotations->contains_null()),
            "native LocalTableScan nested annotations require an owned collection proof");
        if(!output[i]->nullable())nonnull.push_back(i);
    }
    // Collection types carry no top-level NOT NULL contract. Ask DuckDB's
    // native vector validity kernel to prove the actual immutable snapshot;
    // do not extract or evaluate individual values in C++.
    if(!nonnull.empty())data->for_each_chunk([&](const d::DataChunk &chunk) {
        for(auto column:nonnull)require(!d::VectorOperations::HasNull(chunk.data[column]),
            "native LocalTableScan non-null output declaration contains NULL data");
    });
    return data;
}
class InputlessNativeTaskIterator final : public Iterator<d::DataChunk> {
public:
    InputlessNativeTaskIterator(std::shared_ptr<const NativeRDDTaskServices> services,
        std::shared_ptr<task_backend::NativeTaskIterator> inner)
        : services_(std::move(services)), inner_(std::move(inner)) {}
    bool has_next() override { return inner_->has_next(); }
    std::shared_ptr<d::DataChunk> next() override { return inner_->next(); }
private:
    // State/stream must close before the real services owner is released.
    const std::shared_ptr<const NativeRDDTaskServices> services_;
    const std::shared_ptr<task_backend::NativeTaskIterator> inner_;
};
}
NativeRangeRDD::NativeRangeRDD(std::shared_ptr<SparkContext> context,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(std::move(context),{},std::move(detached),std::move(services)),
      range_(std::dynamic_pointer_cast<const e::RangeExec>(region())) {
    require(range_ && !range_->range()->is_streaming(),"native Range requires a batch leaf");
    require(range_->range()->num_slices() && *range_->range()->num_slices()==1 && range_->num_slices()==1,
        "native Range requires explicit numSlices=1");
    require(!range_->is_empty_range() && range_->num_elements()>0,"native Range empty/zero-partition domain is not supported");
    require(range_->output().size()==1 && range_->output()[0] && range_->output()[0]->resolved() &&
        range_->output()[0]->data_type()==d::LogicalType::BIGINT,"native Range requires one resolved BIGINT output");
    const auto attribute=range_->output()[0];
    require(bool(std::dynamic_pointer_cast<const c::AttributeReference>(attribute)),
        "native Range requires its actual AttributeReference output");
    const auto annotations=attribute->type_annotations();
    require(!annotations || (annotations->data_type()==d::LogicalType::BIGINT && annotations->fields().empty() &&
        annotations->children().empty() && !annotations->contains_null()),"native Range output annotations are not qualified");
    partitions_.push_back(std::make_shared<NativeRangeRDDPartition>());
}
const NativeDataSourceRDD &NativeRangeRDD::source_rdd() const {
    throw std::logic_error("native Range owns an internal generator, not a fixed file source");
}
NativeLocalTableRDD::NativeLocalTableRDD(std::shared_ptr<SparkContext> context,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(std::move(context),{},std::move(detached),std::move(services)),
      scan_(std::dynamic_pointer_cast<const e::LocalTableScanExec>(region())), data_(qualified_local_data(scan_)),
      count_(data_->row_count()), parallelism_(*scan_->leaf_node_default_parallelism()) {
    partitions_.push_back(std::make_shared<NativeLocalTableRDDPartition>(count_));
}
const NativeDataSourceRDD &NativeLocalTableRDD::source_rdd() const {
    throw std::logic_error("native LocalTableScan owns an inline collection, not a fixed file source");
}
NativeDataSourceRDD::NativeDataSourceRDD(std::shared_ptr<SparkContext> context, e::SparkPlan::Ptr detached,
        c::Batch::Partitions inputs, std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(std::move(context), {}, std::move(detached), std::move(services)) {
    require(bool(std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(region())),
        "native source RDD region must be the physical Scan");
    require(!inputs.empty() && inputs.size() <= size_t(std::numeric_limits<int32_t>::max()),
        "native fixed source RDD requires its actual fixed input partitions");
    for (const auto &input : inputs) {
        auto fixed = std::dynamic_pointer_cast<const NativeFixedInputPartition>(input);
        require(bool(fixed), "native source RDD requires NativeFixedInputPartition");
        if (!input_) input_ = fixed->input();
        require(fixed->input() == input_, "native Scan partitions have different fixed input owners");
        partitions_.push_back(std::make_shared<NativeSourceRDDPartition>(int32_t(partitions_.size()), std::move(fixed)));
    }
    require(scan_boundary()->output().size() == input_->definition().schema.size(),
        "native fixed source RDD requires an explicit full positional read layout");
    mapping_.resize(scan_boundary()->output().size());
    std::iota(mapping_.begin(), mapping_.end(), uint32_t(0));
}
std::vector<std::string> NativeDataSourceRDD::get_preferred_locations(const rdd::Partition &partition) const {
    const auto &owned = *partitions_.at(size_t(partition.index()));
    require(&owned == &partition, "native source preferred location received a foreign partition");
    return static_cast<const NativeSourceRDDPartition &>(owned).input()->preferred_locations();
}
NativeSortBinding::NativeSortBinding(d::Connection &connection,const e::SortExec &sort,Schema schema)
    : input_(sort.child()->output()), schema_(std::move(schema)), original_orders_(sort.sort_order()),
      orders_(bind_sort_orders(connection,sort)), ordinals_(sort_ordinals(sort)),
      global_(sort.global()), spill_frequency_(sort.test_spill_frequency()) {}
void NativeSortBinding::validate(const e::SortExec &sort,const e::SparkPlan::Attributes &input,const Schema &schema) const {
    require(same_attributes(input_,input) && same_attributes(input_,sort.child()->output()) && schema_==schema &&
        global_==sort.global() && spill_frequency_==sort.test_spill_frequency() && original_orders_.size()==sort.sort_order().size(),
        "native Sort certificate differs from actual child/schema/Sort identity");
    for(size_t i=0;i<original_orders_.size();++i)
        require(original_orders_[i]->fast_equals(*sort.sort_order()[i]),"native Sort certificate key/ordering identity differs");
}
void NativeSortBinding::revalidate(d::Connection &connection,const e::SortExec &sort) const {
    require(sort.sort_order().size()==orders_.size(),"native Sort certificate ordering width differs");
    const auto current=bind_sort_orders(connection,sort);
    for(size_t i=0;i<orders_.size();++i)
        require(current[i]->fast_equals(*orders_[i]),"native Sort ordering qualification differs from frozen certificate");
}
namespace {
NativeLimitBounds collect_bounds(const e::CollectLimitExec &node,NativeCollectLimitScope scope) {
    NativeLimitBounds bounds;
    if(scope==NativeCollectLimitScope::Candidate)bounds.count=uint64_t(node.limit());
    else {bounds.skip=uint64_t(node.offset());if(node.limit()>=0)bounds.count=uint64_t(node.limit()-node.offset());}
    return bounds;
}
void require_collect_child(const e::CollectLimitExec &node,const NativeBatchRDD &parent) {
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()),
        "native Collect parent differs from actual child computation");
    // This increment accepts the genuine fixed-source chain only. Merely
    // advertising Single or matching attributes does not qualify another leaf.
    const NativeBatchRDD *current=&parent;
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current))current=narrow->parent().get();
    require(dynamic_cast<const NativeDataSourceRDD *>(current),"native Collect requires its actual fixed-source chain");
}
}
namespace {
void require_take_ordered_child(const e::TakeOrderedAndProjectExec &node,const NativeBatchRDD &parent) {
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()),
        "native TakeOrdered parent differs from actual child computation");
    const NativeBatchRDD *current=&parent;
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current))current=narrow->parent().get();
    require(dynamic_cast<const NativeDataSourceRDD *>(current),"native TakeOrdered requires its actual fixed-source unary chain");
}
std::vector<uint32_t> take_ordered_ordinals(const e::TakeOrderedAndProjectExec &node) {
    require(!node.sort_order().empty(),"native TakeOrdered requires ordering keys");
    const auto input=node.child()->output();const c::AttributeSeq attributes(input);
    std::vector<uint32_t> result;
    for(const auto &key:node.sort_order()) {
        const auto reference=std::dynamic_pointer_cast<const c::AttributeReference>(key->child());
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
        const auto &key=node.sort_order()[i];const auto qualified=key->native_binding()?key:compiler.bind_order(key);
        const auto bound=compiler.compile_order(*qualified);
        const auto reference=dynamic_cast<const d::BoundReferenceExpression *>(bound.expression.get());
        require(reference && reference->Index()==ordinals[i] && reference->GetReturnType().EqualsIncludingCollation(
            node.child()->output()[ordinals[i]]->data_type()),"native TakeOrdered ordering requires unchanged native input slots");
        result.push_back(qualified);
    }
    return result;
}
NativeLimitBounds take_ordered_bounds(const e::TakeOrderedAndProjectExec &node,NativeTakeOrderedScope scope) {
    require(node.limit()>0 && node.offset()>=0 && node.offset()<node.limit(),"native TakeOrdered bounds are outside this increment");
    NativeLimitBounds result;result.skip=scope==NativeTakeOrderedScope::Final?uint64_t(node.offset()):0;
    result.count=uint64_t(node.limit())-result.skip;return result;
}
}
NativeTakeOrderedBinding::NativeTakeOrderedBinding(d::Connection &connection,const e::TakeOrderedAndProjectExec &node,
        NativeTakeOrderedScope scope,std::shared_ptr<const NativeBatchRDD> parent)
    : actual_(std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(node.clone())),scope_(scope),
      bounds_(take_ordered_bounds(node,scope)),
      input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent))),
      orders_(bind_take_ordered(connection,node)),ordinals_(take_ordered_ordinals(node)) {
    validate(node,*parent);
    if(scope_==NativeTakeOrderedScope::Final) {
        CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.child()->output()));
        for(const auto &project:node.project_list())(void)compiler.compile(project);
    }
}
e::SparkPlan::Attributes NativeTakeOrderedBinding::output_attributes() const {
    return scope_==NativeTakeOrderedScope::Candidate?actual_->child()->output():actual_->output();
}
void NativeTakeOrderedBinding::validate(const e::TakeOrderedAndProjectExec &node,const NativeBatchRDD &parent) const {
    require(node.fast_equals(*actual_) && !node.child()->output().empty() && !node.output().empty() &&
        node.limit()>0 && node.offset()>=0 && node.offset()<node.limit() && parent.get_num_partitions()>0,
        "native TakeOrdered immutable phase or supported bounds differ");
    const auto bounds=take_ordered_bounds(node,scope_);
    require(bounds.count==bounds_.count && bounds.skip==bounds_.skip && take_ordered_ordinals(node)==ordinals_ &&
        orders_.size()==node.sort_order().size(),"native TakeOrdered phase bounds/order changed");
    input_layout_->validate(parent,native_rdd_task_output_schema(parent));
    require(same_attributes(input_layout_->business_attributes(),node.child()->output()),
        "native TakeOrdered phase requires complete actual child output");
    const auto shuffle=dynamic_cast<const NativeShuffledRDD *>(&parent);
    if(scope_==NativeTakeOrderedScope::Candidate) {
        require(parent.get_num_partitions()>1,"native TakeOrdered Candidate requires multiple actual partitions");
        require_take_ordered_child(node,parent);
    } else if(shuffle) {
        require(shuffle->take_ordered_origin() && shuffle->take_ordered_origin()->fast_equals(node) &&
            parent.get_num_partitions()==1 && shuffle->handle()->num_partitions()==1 &&
            dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()),
            "native TakeOrdered Final requires its actual internal Single Shuffle");
        const auto candidate=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(shuffle->parent());
        require(candidate && candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate,
            "native TakeOrdered Final requires its actual Candidate producer");
        candidate->phase_binding()->validate(node,*candidate->parent());
    } else {
        require(parent.get_num_partitions()==1,"native TakeOrdered Final requires one actual partition");
        require_take_ordered_child(node,parent);
    }
}
void NativeTakeOrderedBinding::revalidate(d::Connection &connection,const e::TakeOrderedAndProjectExec &node) const {
    require(node.fast_equals(*actual_),"native TakeOrdered ordering actual owner changed");
    const auto current=bind_take_ordered(connection,node);
    require(current.size()==orders_.size(),"native TakeOrdered native ordering width changed");
    for(size_t i=0;i<orders_.size();++i)
        require(current[i]->fast_equals(*orders_[i]),"native TakeOrdered native ordering qualification changed");
}
NativeTakeOrderedRDD::NativeTakeOrderedRDD(std::shared_ptr<NativeBatchRDD> parent,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services,std::shared_ptr<const NativeTakeOrderedBinding> binding)
    : NativeBatchRDD(parent?parent->context():nullptr,parent_dependency(parent),std::move(detached),std::move(services)),
      parent_(std::move(parent)),binding_(std::move(binding)) {
    const auto node=std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(region());
    require(node && binding_ && this->services()==parent_->services(),"native TakeOrdered phase requires actual same-query binding");
    binding_->validate(*node,*parent_);
}
std::vector<NativeRDDTaskInput> NativeTakeOrderedRDD::task_inputs() const {return {{region()->children().at(0),parent_}};}
const NativeDataSourceRDD &NativeTakeOrderedRDD::source_rdd() const {
    throw std::logic_error("TakeOrdered phase consumes actual computed output, not a source scan");
}
NativeCollectLimitBinding::NativeCollectLimitBinding(const e::CollectLimitExec &node,NativeCollectLimitScope scope,
        std::shared_ptr<const NativeBatchRDD> parent)
    : actual_(std::dynamic_pointer_cast<const e::CollectLimitExec>(node.clone())),scope_(scope),bounds_(collect_bounds(node,scope)),
      input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent))) {validate(node,*parent);}
void NativeCollectLimitBinding::validate(const e::CollectLimitExec &node,const NativeBatchRDD &parent) const {
    require(node.fast_equals(*actual_) && !node.output().empty() && node.offset()>=0 &&
        ((node.limit()>0 && node.offset()<=node.limit()) || (node.limit()==-1 && node.offset()>0)),
        "native Collect immutable phase or supported bounds differ");
    input_layout_->validate(parent,native_rdd_task_output_schema(parent));
    require(same_attributes(node.output(),parent.region()->output()),"native Collect phase actual input output differs");
    const auto shuffle=dynamic_cast<const NativeShuffledRDD *>(&parent);
    if(scope_==NativeCollectLimitScope::Candidate) {
        require(node.limit()>0 && parent.get_num_partitions()>1,"native Collect Candidate requires positive multi-input bound");
        require_collect_child(node,parent);
    } else if(shuffle) {
        require(shuffle->collect_origin() && shuffle->collect_origin()->fast_equals(node) && parent.get_num_partitions()==1 &&
            shuffle->handle()->num_partitions()==1 && dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()),
            "native Collect Final requires its actual internal Single Shuffle");
        shuffle->handle()->validate(shuffle->dependency());
        if(node.limit()>0) {
            const auto candidate=std::dynamic_pointer_cast<NativeCollectLimitRDD>(shuffle->parent());
            require(candidate && candidate->phase_binding()->scope()==NativeCollectLimitScope::Candidate,
                "native Collect Final internal Shuffle has no Candidate");
            candidate->phase_binding()->validate(node,*candidate->parent());
        } else require_collect_child(node,*shuffle->parent());
    } else {require(parent.get_num_partitions()==1,"native Collect direct Final requires one actual partition");require_collect_child(node,parent);}
    const auto current=collect_bounds(node,scope_);
    require(current.count==bounds_.count && current.skip==bounds_.skip,"native Collect phase normalized bounds changed");
}
NativeCollectLimitRDD::NativeCollectLimitRDD(std::shared_ptr<NativeBatchRDD> parent,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services,std::shared_ptr<const NativeCollectLimitBinding> binding)
    : NativeBatchRDD(parent?parent->context():nullptr,parent_dependency(parent),std::move(detached),std::move(services)),
      parent_(std::move(parent)),binding_(std::move(binding)) {
    const auto node=std::dynamic_pointer_cast<const e::CollectLimitExec>(region());
    require(node && binding_ && this->services()==parent_->services(),"native Collect phase requires actual same-query binding");
    binding_->validate(*node,*parent_);
}
std::vector<NativeRDDTaskInput> NativeCollectLimitRDD::task_inputs() const {return {{region()->children().at(0),parent_}};}
const NativeDataSourceRDD &NativeCollectLimitRDD::source_rdd() const {throw std::logic_error("Collect phase consumes actual computed output, not a source scan");}
NativeLimitBinding::NativeLimitBinding(const e::BaseLimitExec &node,std::shared_ptr<const NativeBatchRDD> parent)
    : actual_(std::dynamic_pointer_cast<const e::BaseLimitExec>(node.clone())),
      scope_(dynamic_cast<const e::GlobalLimitExec *>(&node)?NativeLimitScope::Global:NativeLimitScope::Local),
      upper_(node.limit()),offset_(scope_==NativeLimitScope::Global?static_cast<const e::GlobalLimitExec &>(node).offset():0),
      bounds_(native_limit_bounds(node)),input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent))),
      ordering_(node.child()->output_ordering()) {
    validate(node,*parent);
}
void NativeLimitBinding::validate(const e::BaseLimitExec &node,const NativeBatchRDD &parent) const {
    const auto global=dynamic_cast<const e::GlobalLimitExec *>(&node);
    const auto local=dynamic_cast<const e::LocalLimitExec *>(&node);
    require((global || local) && node.fast_equals(*actual_) && node.limit()==upper_ &&
        (global?global->offset():0)==offset_,"native Limit differs from immutable actual phase");
    require(!node.output().empty() && !parent.region()->output().empty(),"zero-business Limit RDD output is not yet supported");
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        same_attributes(node.output(),parent.region()->output()),"native Limit parent/output differs from actual physical child");
    input_layout_->validate(parent,native_rdd_task_output_schema(parent));
    require(e::exchange::ValidateRequirements::validate_node(node),"native Limit has unmet physical requirements");
    if(local)require(scope_==NativeLimitScope::Local && node.limit()>0,"native LocalLimit currently requires a positive bound");
    else require(scope_==NativeLimitScope::Global && parent.get_num_partitions()==1 &&
        node.child()->output_partitioning()->satisfies(*node.required_child_distribution()[0]),
        "native GlobalLimit requires its actual single-partition AllTuples domain");
    const auto current=native_limit_bounds(node);
    require(current.count==bounds_.count && current.skip==bounds_.skip,"native Limit normalized bounds changed");
    const auto order=node.child()->output_ordering();
    require(order.size()==ordering_.size(),"native Limit input ordering changed");
    for(size_t i=0;i<order.size();++i)require(order[i]->fast_equals(*ordering_[i]),"native Limit input ordering changed");
}
NativeNarrowRDD::NativeNarrowRDD(std::shared_ptr<NativeBatchRDD> parent, e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services, std::shared_ptr<const NativeSortBinding> sort_binding,
        std::shared_ptr<const NativeLimitBinding> limit_binding)
    : NativeBatchRDD(parent ? parent->context() : nullptr, parent_dependency(parent), std::move(detached), std::move(services)),
      parent_(std::move(parent)), sort_binding_(std::move(sort_binding)), limit_binding_(std::move(limit_binding)) {
    require(region()->children().size() == 1 &&
        (bool(std::dynamic_pointer_cast<const e::ProjectExec>(region())) || bool(std::dynamic_pointer_cast<const e::FilterExec>(region())) || bool(std::dynamic_pointer_cast<const e::SortExec>(region())) || bool(std::dynamic_pointer_cast<const e::BaseLimitExec>(region()))),
        "native narrow RDD requires its Project/Filter/Sort/Limit region");
    require(this->services() == parent_->services(), "native narrow parent belongs to different Task services");
    const auto sort=std::dynamic_pointer_cast<const e::SortExec>(region());
    require(bool(sort)==bool(sort_binding_),"native Sort RDD requires its actual immutable ordering certificate");
    if(sort)sort_binding_->validate(*sort,parent_->region()->output(),native_rdd_task_output_schema(*parent_));
    const auto limit=std::dynamic_pointer_cast<const e::BaseLimitExec>(region());
    require(bool(limit)==bool(limit_binding_),"native Limit RDD requires its actual immutable phase binding");
    if(limit)limit_binding_->validate(*limit,*parent_);
    require(region()->children()[0]->fast_equals(*parent_->region()) &&
        same_attributes(region()->children()[0]->output(), parent_->region()->output()),
        "native narrow RDD parent does not match the planned physical input");
}
NativeHashShuffleBinding::NativeHashShuffleBinding(const c::HashPartitioning &partitioning,
        e::SparkPlan::Attributes input,Schema schema)
    : buckets_(partitioning.num_partitions()), input_(std::move(input)), schema_(std::move(schema)),
      input_ordinals_(hash_ordinals(partitioning,input_,schema_)), key_expr_ids_(hash_expr_ids(partitioning)),
      hash_(hash_contract(input_,input_ordinals_)) {}
void NativeHashShuffleBinding::validate(const c::HashPartitioning &partitioning,
        const e::SparkPlan::Attributes &input,const Schema &schema) const {
    require(input.size()==input_.size() && schema==schema_ && partitioning.num_partitions()==buckets_,
        "native Hash binding schema/partition count differs from its sealed input");
    for (size_t i=0;i<input.size();++i)
        require(input[i] && input[i]->fast_equals(*input_[i]),"native Hash binding input occurrence differs");
    NativeHashShuffleBinding expected(partitioning,input,schema);
    require(input_ordinals_==expected.input_ordinals_ && key_expr_ids_==expected.key_expr_ids_ &&
        hash_.equals(expected.hash_),"native Hash binding keys/family differ from sealed contract");
}
bool NativeHashShuffleBinding::matches_key(size_t index, const c::AttributeReference &reference) const {
    return index<input_ordinals_.size() && reference.expr_id()==key_expr_ids_[index] &&
        same_key_reference(reference,*input_.at(input_ordinals_[index]));
}
NativeShuffledRDD::NativeShuffledRDD(std::shared_ptr<NativeBatchRDD> parent, e::SparkPlan::Ptr detached,
        std::shared_ptr<NativeBatchShuffleDependency> dependency, std::shared_ptr<const NativeRDDPlanningServices> services,
        std::shared_ptr<const NativeHashShuffleBinding> hash_binding, InternalOrigin internal_origin)
    : NativeBatchRDD(parent ? parent->context() : nullptr, {dependency}, std::move(detached), std::move(services)),
      parent_(std::move(parent)), internal_origin_(std::move(internal_origin)), dependency_(std::move(dependency)),
      handle_(dependency_ ? std::dynamic_pointer_cast<const NativeShuffleHandle>(dependency_->shuffle_handle()) : nullptr),
      input_schema_(native_rdd_task_output_schema(*parent_)),
      hash_binding_(std::move(hash_binding)), specs_(ordinary_specs(dependency_->partitioner()->num_partitions())),
      partitioner_(std::make_shared<rdd::CoalescedPartitioner>(dependency_->partitioner(), ordinary_starts(specs_.size()))) {
    require(bool(handle_), "native Gather requires its actual NativeShuffleHandle");
    handle_->validate(dependency_);
    require(dependency_->rdd() == parent_ && this->services() == parent_->services(), "native Gather parent identity differs");
    const auto &collect_origin_=collect_origin();
    if(const auto &topk=take_ordered_origin()) {
        const auto candidate=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(parent_);
        require(candidate && candidate->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
            region()->fast_equals(*topk) && parent_->get_num_partitions()>1 && !hash_binding_ &&
            dynamic_cast<const rdd::ConstantPartitioner *>(dependency_->partitioner().get()) && handle_->num_partitions()==1,
            "native TakeOrdered internal Single Shuffle differs");
        candidate->phase_binding()->validate(*topk,*candidate->parent());
        for(size_t i=0;i<specs_.size();++i)
            partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(int32_t(i),specs_[i]));
        return;
    }
    if(collect_origin_) {
        const auto candidate=std::dynamic_pointer_cast<NativeCollectLimitRDD>(parent_);
        require(region()->fast_equals(*collect_origin_) && parent_->get_num_partitions()>1 && !hash_binding_ &&
            dynamic_cast<const rdd::ConstantPartitioner *>(dependency_->partitioner().get()) && handle_->num_partitions()==1 &&
            same_attributes(region()->output(),parent_->region()->output()),"native Collect internal Single Shuffle differs");
        if(collect_origin_->limit()>0) {
            require(candidate && candidate->phase_binding()->scope()==NativeCollectLimitScope::Candidate,
                "native Collect positive multi-input Shuffle requires Candidate producer");
            candidate->phase_binding()->validate(*collect_origin_,*candidate->parent());
        } else require(collect_origin_->limit()==-1 && collect_origin_->offset()>0 &&
            collect_origin_->child()->fast_equals(*parent_->region()),"native Collect offset-only Shuffle requires its actual child");
        for(size_t i=0;i<specs_.size();++i)
            partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(int32_t(i),specs_[i]));
        return;
    }
    require(bool(std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(region())) &&
        region()->children().size() == 1 && region()->children()[0]->fast_equals(*parent_->region()) &&
        same_attributes(region()->output(),parent_->region()->output()), "native Gather physical child differs");
    // Sealed positional input schema is exactly the producer Task output schema.
    (void)native_rdd_task_output_schema(*parent_, input_schema_);
    const auto exchange=std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(region());
    if (hash_binding_) {
        const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(exchange->output_partitioning());
        require(hash && dynamic_cast<const rdd::PartitionIdPassthrough *>(dependency_->partitioner().get()) &&
            hash->num_partitions()==handle_->num_partitions(),"native Hash declaration partitioner differs");
        hash_binding_->validate(*hash,parent_->region()->output(),input_schema_);
    } else require(std::dynamic_pointer_cast<const c::SinglePartition>(exchange->output_partitioning()) &&
        dynamic_cast<const rdd::ConstantPartitioner *>(dependency_->partitioner().get()) && handle_->num_partitions()==1,
        "native Single declaration partitioner differs");
    for(size_t i=0;i<specs_.size();++i)
        partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(int32_t(i),specs_[i]));
}
const std::shared_ptr<const e::CollectLimitExec> &NativeShuffledRDD::collect_origin() const {
    static const std::shared_ptr<const e::CollectLimitExec> empty;
    const auto value=std::get_if<std::shared_ptr<const e::CollectLimitExec>>(&internal_origin_);
    return value?*value:empty;
}
const std::shared_ptr<const e::TakeOrderedAndProjectExec> &NativeShuffledRDD::take_ordered_origin() const {
    static const std::shared_ptr<const e::TakeOrderedAndProjectExec> empty;
    const auto value=std::get_if<std::shared_ptr<const e::TakeOrderedAndProjectExec>>(&internal_origin_);
    return value?*value:empty;
}
const NativeDataSourceRDD &NativeShuffledRDD::source_rdd() const {
    throw std::logic_error("Shuffle boundary has no fixed source RDD");
}
std::vector<std::string> NativeShuffledRDD::get_preferred_locations(const rdd::Partition &) const {
    throw std::logic_error("native Shuffle preferred locations require actual MapOutputTracker");
}
NativeJoinRDDPartition::NativeJoinRDDPartition(int32_t index, std::shared_ptr<const rdd::Partition> left,
        std::shared_ptr<const rdd::Partition> right) : index_(index), left_(std::move(left)), right_(std::move(right)) {
    require(index_>=0 && left_ && right_ && left_->index()==index_ && right_->index()==index_,
        "native Join zipped partition differs from its actual parents");
}
NativeJoinRDD::NativeJoinRDD(std::shared_ptr<NativeShuffledRDD> left, std::shared_ptr<NativeShuffledRDD> right,
        e::SparkPlan::Ptr detached, std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(left->context(), {std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(left),
        std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(right)},std::move(detached),std::move(services)),
      left_(std::move(left)), right_(std::move(right)) {
    const auto join=std::dynamic_pointer_cast<const e::joins::ShuffledHashJoinExec>(region());
    require(bool(join), "native Join RDD requires its actual ShuffledHashJoin region");qualify_join(*join,left_,right_);
}
NativePartitionCoalescer::Groups NativeContiguousPartitionCoalescer::coalesce(int32_t requested,
        const rdd::RDDNode::Partitions &parents) const {
    require(requested>0 && !parents.empty() && parents.size()<=size_t(INT32_MAX),
        "native Coalesce policy requires positive requested/actual partition domains");
    const auto count=std::min<size_t>(size_t(requested),parents.size());Groups result;
    for(size_t i=0;i<count;++i) {
        const auto begin=(uint64_t(i)*parents.size())/count;
        const auto end=(uint64_t(i+1)*parents.size())/count;
        result.emplace_back(parents.begin()+begin,parents.begin()+end);
    }
    return result;
}
NativeCoalescedRDDPartition::NativeCoalescedRDDPartition(int32_t index,NativePartitionCoalescer::Group parents)
    : index_(index),parents_(std::move(parents)) {
    require(index_>=0 && !parents_.empty(),"native Coalesce partition requires its actual nonempty parent group");
    for(const auto &part:parents_) { require(bool(part),"native Coalesce partition has a null parent");indices_.push_back(part->index()); }
}
NativeCoalescedRDD::NativeCoalescedRDD(std::shared_ptr<NativeBatchRDD> parent,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services,NativePartitionCoalescer::Groups groups)
    : NativeBatchRDD(parent->context(),{std::make_shared<NativeCoalescedDependency>(parent,groups)},
        std::move(detached),std::move(services)),parent_(std::move(parent)) {
    for(auto &group:groups)partitions_.push_back(std::make_shared<NativeCoalescedRDDPartition>(int32_t(partitions_.size()),std::move(group)));
    validate();
}
void NativeCoalescedRDD::validate() const {
    const auto node=std::dynamic_pointer_cast<const e::CoalesceExec>(region());
    require(bool(node),"native Coalesce requires its actual CoalesceExec owner");
    qualify_coalesce_input(*node,parent_,services(),context());
    const auto parts=parent_->partitions();const auto deps=dependencies();
    require(partitions_.size()==std::min<size_t>(size_t(node->num_partitions()),parts->size()) && deps->size()==1,
        "native Coalesce grouping count differs from its actual requested/parent domain");
    const auto dependency=std::dynamic_pointer_cast<NativeCoalescedDependency>(deps->front());
    require(dependency && dependency->rdd()==parent_ && dependency->get_parents(-1).empty() &&
        dependency->get_parents(int32_t(partitions_.size())).empty(),"native Coalesce lost its actual many-parent narrow dependency");
    std::vector<bool> seen(parts->size(),false);
    for(size_t i=0;i<partitions_.size();++i) {
        const auto part=std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(partitions_[i]);
        require(part && part->index()==int32_t(i) && !part->parent_partitions().empty() &&
            dependency->get_parents(int32_t(i))==part->parent_indices(),"native Coalesce dependency differs from its actual partition group");
        for(const auto &parent:part->parent_partitions()) {
            require(parent && parent->index()>=0 && size_t(parent->index())<parts->size() &&
                parts->at(size_t(parent->index()))==parent && !seen[size_t(parent->index())],
                "native Coalesce policy returned a foreign or repeated parent partition");
            seen[size_t(parent->index())]=true;
        }
    }
    require(std::all_of(seen.begin(),seen.end(),[](bool value){return value;}),"native Coalesce policy omitted an actual parent partition");
}
const NativeCoalescedRDDPartition &NativeCoalescedRDD::actual_partition(const rdd::Partition &input) const {
    require(input.index()>=0 && size_t(input.index())<partitions_.size() && partitions_[size_t(input.index())].get()==&input,
        "native Coalesce received a foreign partition owner");
    return static_cast<const NativeCoalescedRDDPartition &>(input);
}
std::vector<NativeRDDTaskInput> NativeCoalescedRDD::task_inputs() const {
    validate();return {{input_boundary(),shared_owner(source_rdd())}};
}
const NativeDataSourceRDD &NativeCoalescedRDD::source_rdd() const { return parent_->source_rdd(); }
std::vector<std::string> NativeCoalescedRDD::get_preferred_locations(const rdd::Partition &input) const {
    (void)actual_partition(input);return {};
}
NativeUnionRDD::NativeUnionRDD(std::vector<std::shared_ptr<NativeBatchRDD>> parents,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(parents.front()->context(),union_dependencies(parents),std::move(detached),std::move(services)),
      parents_(std::move(parents)) {
    for(size_t side=0;side<parents_.size();++side)
        for(const auto &partition:*parents_[side]->partitions())
            partitions_.push_back(std::make_shared<NativeUnionRDDPartition>(int32_t(partitions_.size()),side,partition));
    validate();
}
void NativeUnionRDD::validate() const {
    const auto node=std::dynamic_pointer_cast<const e::UnionExec>(region());
    require(bool(node),"native Union requires its actual UnionExec owner");
    qualify_union_inputs(*node,parents_,services(),context());
    const auto deps=dependencies();
    require(deps->size()==parents_.size(),"native Union lost its actual RangeDependency occurrences");
    size_t offset=0;
    for(size_t side=0;side<parents_.size();++side) {
        const auto parts=parents_[side]->partitions();
        const auto dependency=std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(deps->at(side));
        require(dependency && dependency->rdd()==parents_[side] &&
            dependency->get_parents(int32_t(offset)-1).empty() &&
            dependency->get_parents(int32_t(offset+parts->size())).empty(),
            "native Union RangeDependency lost its actual parent/range");
        for(size_t i=0;i<parts->size();++i) {
            require(offset+i<partitions_.size(),"native Union actual partition domain is incomplete");
            const auto partition=std::dynamic_pointer_cast<const NativeUnionRDDPartition>(partitions_[offset+i]);
            require(partition && partition->index()==int32_t(offset+i) && partition->parent_index()==side &&
                partition->parent_partition()==parts->at(i) &&
                dependency->get_parents(partition->index())==std::vector<int32_t>{int32_t(i)},
                "native Union partition differs from its actual branch/parent mapping");
        }
        offset+=parts->size();
    }
    require(offset==partitions_.size(),"native Union actual partition domain contains an extra entry");
}
const NativeUnionRDDPartition &NativeUnionRDD::actual_partition(const rdd::Partition &input) const {
    require(input.index()>=0 && size_t(input.index())<partitions_.size() &&
        partitions_[size_t(input.index())].get()==&input,"native Union received a foreign partition owner");
    const auto &partition=static_cast<const NativeUnionRDDPartition &>(input);
    require(partition.parent_index()<parents_.size(),"native Union parent occurrence is missing");
    const auto parts=parents_[partition.parent_index()]->partitions();
    require(partition.parent_partition()->index()>=0 && size_t(partition.parent_partition()->index())<parts->size() &&
        parts->at(size_t(partition.parent_partition()->index()))==partition.parent_partition(),
        "native Union lost its actual parent partition");
    return partition;
}
std::vector<NativeRDDTaskInput> NativeUnionRDD::task_inputs() const {
    validate();std::vector<NativeRDDTaskInput> result;
    for(size_t i=0;i<parents_.size();++i)result.push_back({region()->children()[i],parents_[i]});
    return result;
}
const NativeBatchRDD &NativeUnionRDD::boundary_rdd() const {
    throw std::logic_error("native Union has multiple actual parent computation boundaries");
}
const NativeDataSourceRDD &NativeUnionRDD::source_rdd() const {
    throw std::logic_error("native Union has multiple actual fixed-source occurrences");
}
std::vector<std::string> NativeUnionRDD::get_preferred_locations(const rdd::Partition &input) const {
    const auto &partition=actual_partition(input);
    return parents_[partition.parent_index()]->preferred_locations(*partition.parent_partition());
}
NativeBatchRDD::Partitions NativeJoinRDD::get_partitions() const {
    const auto left=left_->partitions(),right=right_->partitions();
    require(left->size()==right->size(),"native Join cannot zip unequal partition counts");
    Partitions result;
    for(size_t i=0;i<left->size();++i)result.push_back(std::make_shared<NativeJoinRDDPartition>(int32_t(i),left->at(i),right->at(i)));
    return result;
}
const NativeBatchRDD &NativeJoinRDD::boundary_rdd() const { throw std::logic_error("multi-input native Join has no singular boundary RDD"); }
const NativeDataSourceRDD &NativeJoinRDD::source_rdd() const { throw std::logic_error("multi-input native Join has no singular source RDD"); }
std::vector<std::string> NativeJoinRDD::get_preferred_locations(const rdd::Partition &) const {
    throw std::logic_error("native Join preferred locations require actual Shuffle MapOutputTracker");
}
execution::SparkPlan::Attributes NativeRDDOutputLayout::actual_attributes(const NativeBatchRDD &owner) {
    if(const auto topk=dynamic_cast<const NativeTakeOrderedRDD *>(&owner)) {
        const auto actual=std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(owner.region());
        require(actual && topk->phase_binding(),"native TakeOrdered layout requires its actual phase owner");
        topk->phase_binding()->validate(*actual,*topk->parent());
        return topk->phase_binding()->output_attributes();
    }
    if(const auto shuffle=dynamic_cast<const NativeShuffledRDD *>(&owner)) {
        if(const auto &actual=shuffle->take_ordered_origin()) {
            const auto producer=std::dynamic_pointer_cast<NativeTakeOrderedRDD>(shuffle->parent());
            require(producer && producer->phase_binding()->scope()==NativeTakeOrderedScope::Candidate &&
                owner.region()->fast_equals(*actual) && owner.get_num_partitions()==1 &&
                shuffle->handle()->num_partitions()==1 && !shuffle->hash_binding() &&
                dynamic_cast<const rdd::ConstantPartitioner *>(shuffle->dependency()->partitioner().get()) &&
                shuffle->dependency()->rdd()==producer && producer->services()==owner.services() &&
                producer->context()==owner.context(),"native TakeOrdered layout internal Shuffle owner differs");
            shuffle->handle()->validate(shuffle->dependency());
            producer->phase_binding()->validate(*actual,*producer->parent());
            return actual_attributes(*producer);
        }
    }
    return owner.region()->output();
}
NativeRDDOutputLayout::NativeRDDOutputLayout(std::shared_ptr<const NativeBatchRDD> owner,std::optional<Schema> storage)
    : owner_(std::move(owner)),attributes_(actual_attributes(*owner_)) {
    if(attributes_.empty()) {
        const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(owner_);
        const auto project=std::dynamic_pointer_cast<const e::ProjectExec>(owner_->region());
        require(narrow && project && project->project_list().empty(),
            "native zero-column output requires its actual empty Project RDD owner");
        schema_={{1,"__native_rdd_row_domain",{TypeKind::BigInt},false}};
        require(!storage || *storage==schema_,"native zero-column storage differs from canonical row carrier layout");
        row_carrier_=0;
    } else {
        if(storage) {
            validate_storage_schema(*storage);
            require(storage->size()==attributes_.size(),"native RDD storage output width differs from physical output");
            for(size_t i=0;i<attributes_.size();++i)
                require((*storage)[i].type==encode_duckdb_storage_type(native_boundary_storage_type(attributes_[i]->data_type())) &&
                    (!attributes_[i]->nullable() || (*storage)[i].nullable),
                    "native RDD storage output type/nullability differs from physical output");
            schema_=std::move(*storage);
        } else for(const auto &attribute:attributes_) {
            const auto name="__native_rdd_slot_"+std::to_string(schema_.size()+1);
            schema_.push_back({uint32_t(schema_.size()+1),name,
                encode_duckdb_storage_type(native_boundary_storage_type(attribute->data_type())),attribute->nullable()});
        }
        for(uint32_t i=0;i<attributes_.size();++i)mapping_.push_back(i);
    }
    validate_storage_schema(schema_);
}
void NativeRDDOutputLayout::validate(const NativeBatchRDD &actual_owner,const Schema &schema) const {
    require(owner_.get()==&actual_owner && same_attributes(actual_attributes(actual_owner),attributes_) && schema==schema_,
        "native output layout differs from actual RDD owner/physical schema");
}
void NativeRDDOutputLayout::validate_native(const NativeBatchRDD &actual_owner,d::LogicalOperator &root,const NativeRowDomainBinding &proof) const {
    validate(actual_owner,schema_);
    proof.validate(root);
    require(proof.carries_zero_column_rows()==bool(row_carrier_) && root.types.size()==schema_.size(),
        "native output layout differs from actual retained row domain");
    if(row_carrier_)require(*row_carrier_==0 && root.types[0]==d::LogicalType::BIGINT && mapping_.empty(),
        "native row carrier is not its canonical private slot");
    for(size_t i=0;i<attributes_.size();++i)
        require(mapping_[i]<root.types.size() && root.types[mapping_[i]].EqualsIncludingCollation(attributes_[i]->data_type()),
            "native output business mapping differs from physical attributes");
    for(size_t i=0;i<schema_.size();++i)
        require(decode_duckdb_type(schema_[i].type).EqualsIncludingCollation(native_boundary_storage_type(root.types[i])),
            "native output carrier type differs from sealed storage schema");
}
NativeRDDOutputLayout native_rdd_output_layout(const NativeBatchRDD &rdd,const std::optional<Schema> &schema) {
    return NativeRDDOutputLayout(shared_owner(rdd),schema);
}
Schema native_rdd_task_output_schema(const NativeBatchRDD &rdd,const std::optional<Schema> &storage_schema) {
    return native_rdd_output_layout(rdd,storage_schema).storage_schema();
}
namespace {
NativeRDDCompiledRegion compile_union_identity(const NativeUnionRDD &rdd,std::optional<size_t> branch,
        const std::optional<Schema> &storage_schema) {
    rdd.validate();
    require(!branch || *branch<rdd.parents().size(),"native Union branch occurrence is outside its actual parent domain");
    const auto &input=branch?*rdd.parents()[*branch]:static_cast<const NativeBatchRDD &>(rdd);
    const auto input_layout=native_rdd_output_layout(input);
    input_layout.validate(input,native_rdd_task_output_schema(input));
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    const auto output=rdd.region()->output();
    require(input_layout.business_attributes().size()==output.size(),"native Union actual positional input width changed");
    NativeTaskSource source;source.port=1;
    source.identity=branch?"__native_union_branch_"+std::to_string(*branch)+"_input":"__native_union_common_input";
    source.schema=input_layout.storage_schema();
    auto session=rdd.services()->open_compile_session();require(bool(session),"native Union compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    auto child=compile_native_boundary_input(connection,input_layout.business_attributes(),source,*binder,NativeInputProjection::identity());
    child->ResolveOperatorTypes();const auto columns=child->GetColumnBindings();
    d::vector<d::unique_ptr<d::Expression>> expressions;
    for(size_t i=0;i<output.size();++i) {
        require(child->types[i].EqualsIncludingCollation(output[i]->data_type()),
            "native Union branch input requires the actual aligned output type");
        expressions.push_back(d::make_uniq<d::BoundColumnRefExpression>(output[i]->data_type(),columns[i]));
    }
    auto project=d::make_uniq<d::LogicalProjection>(binder->GenerateTableIndex(),std::move(expressions));
    project->children.push_back(std::move(child));project->ResolveOperatorTypes();plan.root=std::move(project);
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},layout->storage_schema());
    return {std::move(checked),1,{{branch?uint32_t(*branch):0,1}},std::move(layout)};
}
}
NativeRDDCompiledRegion compile_native_union_branch(const NativeUnionRDD &rdd,size_t branch,
        const std::optional<Schema> &storage_schema) {
    return compile_union_identity(rdd,branch,storage_schema);
}
NativeRDDCompiledRegion compile_native_union_concat(const NativeUnionRDD &rdd,const std::optional<Schema> &storage_schema) {
    return compile_union_identity(rdd,{},storage_schema);
}
const NativeCoalescedRDD *native_coalesced_input(const NativeBatchRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchRDD *current=&root;
    std::vector<const NativeNarrowRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current)) {
        prefix.push_back(narrow);current=narrow->parent().get();
    }
    const auto coalesced=dynamic_cast<const NativeCoalescedRDD *>(current);
    if(!coalesced)return nullptr;
    coalesced->validate();
    const auto parts=coalesced->partitions();
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(std::dynamic_pointer_cast<const e::ProjectExec>(node)) ||
            bool(std::dynamic_pointer_cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Coalesce supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter consumers");
        require(narrow->services()==coalesced->services() && narrow->context()==coalesced->context() &&
            parent->services()==coalesced->services() && parent->context()==coalesced->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Coalesce consumer lost its actual same-query physical child");
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Coalesce consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Coalesce consumer changed its actual partition index");
    }
    return coalesced;
}
const NativeUnionRDD *native_union_input(const NativeBatchRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchRDD *current=&root;
    std::vector<const NativeNarrowRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current)) {
        prefix.push_back(narrow);current=narrow->parent().get();
    }
    const auto union_rdd=dynamic_cast<const NativeUnionRDD *>(current);
    if(!union_rdd)return nullptr;
    union_rdd->validate();
    const auto parts=union_rdd->partitions();
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(std::dynamic_pointer_cast<const e::ProjectExec>(node)) ||
            bool(std::dynamic_pointer_cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Union supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Union requires deterministic Project/Filter consumers");
        require(narrow->services()==union_rdd->services() && narrow->context()==union_rdd->context() &&
            parent->services()==union_rdd->services() && parent->context()==union_rdd->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Union consumer lost its actual same-query physical child");
        if(const auto filter=std::dynamic_pointer_cast<const e::FilterExec>(node)) {
            const auto input=filter->child()->output(),output=filter->output();
            const c::AttributeSeq attributes(input);
            // Filter's source metadata refines by ExprId, while native binding
            // filters only the first matching ordinal. Equal IDs in Union's
            // distinct common slots do not prove equal values/nullability.
            // Reject unproved cross-slot strengthening without changing the PP.
            for(size_t i=0;i<input.size();++i)if(input[i]->nullable() && !output[i]->nullable())
                require(attributes.index_of(input[i]->expr_id())==int32_t(i),
                    "native Union Filter cannot prove duplicate-ExprId nullable refinement for this ordinal");
        }
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Union consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Union consumer changed its actual partition index");
    }
    return union_rdd;
}
const NativeWindowRDD *native_window_input(const NativeBatchRDD &root) {
    // Locate first. Unrelated existing Sort/Limit chains keep their original
    // compilation paths; their non-P/F nodes are not rejected by this helper.
    const NativeBatchRDD *current=&root;
    std::vector<const NativeNarrowRDD *> prefix;
    while(const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current)) {
        prefix.push_back(narrow);current=narrow->parent().get();
    }
    const auto window_rdd=dynamic_cast<const NativeWindowRDD *>(current);
    if(!window_rdd)return nullptr;
    window_rdd->validate();
    const auto parts=window_rdd->partitions();
    require(!parts->empty() && parts->size()==size_t(window_rdd->get_num_partitions()),
        "native Window consumer requires its complete actual partition domain");
    for(const auto narrow:prefix) {
        const auto node=narrow->region();const auto &parent=narrow->parent();
        require((bool(std::dynamic_pointer_cast<const e::ProjectExec>(node)) ||
            bool(std::dynamic_pointer_cast<const e::FilterExec>(node))) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Window supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Window requires deterministic Project/Filter consumers");
        require(narrow->services()==window_rdd->services() && narrow->context()==window_rdd->context() &&
            parent->services()==window_rdd->services() && parent->context()==window_rdd->context() &&
            node->children().size()==1 && node->children()[0]->fast_equals(*parent->region()) &&
            same_attributes(node->children()[0]->output(),parent->region()->output()),
            "native Window consumer lost its actual same-query physical child");
        if(const auto filter=std::dynamic_pointer_cast<const e::FilterExec>(node)) {
            const auto input=filter->child()->output(),output=filter->output();
            const c::AttributeSeq attributes(input);
            // Filter's source metadata refines by ExprId, while native binding
            // filters only the first matching ordinal. Equal IDs in Project's
            // repeated output slots do not prove equal values/nullability.
            // Reject unproved cross-slot strengthening without changing the PP.
            for(size_t i=0;i<input.size();++i)if(input[i]->nullable() && !output[i]->nullable())
                require(attributes.index_of(input[i]->expr_id())==int32_t(i),
                    "native Window Filter cannot prove duplicate-ExprId nullable refinement for this ordinal");
        }
        const auto deps=narrow->dependencies();
        const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
        require(dependency && dependency->rdd()==parent && *narrow->partitions()==*parts && *parent->partitions()==*parts,
            "native Window consumer lost its actual one-to-one partition domain");
        for(size_t i=0;i<parts->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Window consumer changed its actual partition index");
    }
    return window_rdd;
}
NativeRDDCompiledRegion compile_native_coalesced_region(const NativeBatchRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    const auto coalesced=native_coalesced_input(rdd);
    require(coalesced,"native Coalesce compilation requires its actual grouped-source scope");
    // Only nodes from the final root's clone are used as compiler cutoffs.
    // Equal nodes in parent RDD clones must never replace their identities.
    auto cutoff=rdd.region();const NativeBatchRDD *current=&rdd;
    while(current!=coalesced) {
        const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current);
        require(narrow && cutoff->children().size()==1 && cutoff->fast_equals(*current->region()) &&
            same_attributes(cutoff->output(),current->region()->output()),
            "native Coalesce consumer differs from the actual whole-root tree");
        cutoff=cutoff->children()[0];current=narrow->parent().get();
    }
    require(bool(std::dynamic_pointer_cast<const e::CoalesceExec>(cutoff)) && cutoff->children().size()==1 &&
        cutoff->fast_equals(*coalesced->region()) && same_attributes(cutoff->output(),coalesced->region()->output()),
        "native Coalesce whole-root cutoff differs from its actual owner");
    const auto scan=std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(rdd.input_boundary());
    const auto &source_rdd=coalesced->source_rdd();
    require(scan && scan->fast_equals(*source_rdd.region()) &&
        same_attributes(scan->output(),source_rdd.region()->output()),"native Coalesce lost its actual source cutoff");
    NativeTaskSource source;source.port=1;source.identity=source_rdd.input()->table_name();
    source.schema=source_rdd.input()->definition().schema;
    const auto mapping=source_rdd.output_to_source_column();
    auto session=rdd.services()->open_compile_session();require(bool(session),"native Coalesce compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    std::vector<NativeTaskInputBinding> bindings{{scan,[&](d::Connection &target,const NativeTaskIndexAllocator &) {
        return compile_native_scan_input(target,*scan,source,*binder,mapping);
    }}};
    NativeTaskRegionOptions options;options.allocate_index=[&]{return binder->GenerateTableIndex();};
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,cutoff->children()[0],bindings,options);
    if(&rdd!=coalesced) {
        std::vector<NativeTaskInputBinding> grouped{{cutoff,[&](d::Connection &,const NativeTaskIndexAllocator &) {
            return std::move(plan.root);
        }}};
        // The logical Coalesce only groups fixed inputs. The compiled subtree
        // keeps its genuine row-local pipeline and is consumed exactly once.
        plan.root=compile_native_task_region(connection,rdd.region(),grouped,options);
    }
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchRDD &rdd, const std::optional<Schema> &storage_schema) {
    if(native_coalesced_input(rdd))
        return compile_native_coalesced_region(rdd,storage_schema);
    if(const auto union_rdd=native_union_input(rdd))
        require(&rdd==union_rdd,"native Union consumer compilation requires its actual Union computed cutoff");
    if(const auto window_rdd=native_window_input(rdd))
        require(&rdd==window_rdd,"native Window consumer compilation requires its actual Window computed cutoff");
    NativeRDDRegionSelection selection;selection.root=shared_owner(rdd);
    for (const auto &input:rdd.task_inputs()) selection.inputs.push_back({input.boundary,input.owner,
        dynamic_cast<const NativeWindowRDD *>(&rdd)?std::optional<Schema>(native_rdd_task_output_schema(*input.owner)):std::optional<Schema>{},
        (dynamic_cast<const NativeCollectLimitRDD *>(&rdd) || dynamic_cast<const NativeTakeOrderedRDD *>(&rdd)) && dynamic_cast<const NativeDataSourceRDD *>(input.owner.get())?
            NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary});
    return compile_native_rdd_region(selection,storage_schema);
}
std::optional<std::vector<std::optional<uint32_t>>> native_ordered_local_input_mapping(const NativeNarrowRDD &rdd) {
    const auto project=std::dynamic_pointer_cast<const e::ProjectExec>(rdd.region());
    const auto filter=std::dynamic_pointer_cast<const e::FilterExec>(rdd.region());
    if((!project && !filter) || rdd.region()->output_ordering().empty())return {};
    require(rdd.parent() && rdd.region()->children().size()==1 &&
        rdd.region()->children()[0]->fast_equals(*rdd.parent()->region()) &&
        same_attributes(rdd.region()->children()[0]->output(),rdd.parent()->region()->output()),
        "ordered local metadata has no actual immediate parent");
    const auto input=rdd.parent()->region()->output(),output=rdd.region()->output();
    const auto ordering=rdd.parent()->region()->output_ordering();
    if(ordering.empty() || output.empty())return {};
    std::vector<std::optional<uint32_t>> mapping(output.size());
    for(size_t i=0;i<output.size();++i) {
        c::Expression::Ptr expression=filter?c::Expression::Ptr(output[i]):c::Expression::Ptr(project->project_list().at(i));
        while(const auto alias=std::dynamic_pointer_cast<const c::Alias>(expression))expression=alias->child();
        const auto reference=std::dynamic_pointer_cast<const c::AttributeReference>(expression);
        if(!reference)continue;
        const int32_t index=c::AttributeSeq(input).index_of(reference->expr_id());
        require(index>=0 && size_t(index)<input.size(),"ordered local direct reference has no actual input occurrence");
        const auto &actual=input[size_t(index)];
        if(filter && output[i]->nullable()!=actual->nullable())return {};
        require(same_key_reference(*reference,*actual),"ordered local direct reference differs from its actual input occurrence");
        const auto normalized=output[i]->with_name(actual->name())->with_expr_id(actual->expr_id())->with_qualifier(actual->qualifier());
        // Do not change an existing ValueId's nullable or annotation contract.
        // Filter refinement and metadata-changing aliases retain the old path.
        if(!normalized->fast_equals(*actual))return {};
        mapping[i]=uint32_t(index);
    }
    for(const auto &order:ordering) {
        const auto key=std::dynamic_pointer_cast<const c::AttributeReference>(order->child());
        const int32_t index=key?c::AttributeSeq(input).index_of(key->expr_id()):-1;
        if(index<0 || !same_key_reference(*key,*input[size_t(index)]) ||
            std::none_of(mapping.begin(),mapping.end(),[&](const auto &slot){return slot && *slot==uint32_t(index);}))return {};
    }
    return mapping;
}
namespace {
NativeRDDCompiledRegion compile_take_ordered_phase(const NativeTakeOrderedRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    const auto actual=std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(rdd.region());
    require(actual && selection.inputs.size()==1 && selection.inputs[0].owner==rdd.parent() &&
        selection.inputs[0].boundary==rdd.region()->children()[0],"native TakeOrdered requires its exact actual phase input owner");
    const auto &input=selection.inputs[0];
    require(input.role==(dynamic_cast<const NativeDataSourceRDD *>(input.owner.get())?
        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary),
        "native TakeOrdered requires its actual computed output input role");
    require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),
        "native TakeOrdered cutoff belongs to another query");
    const auto &binding=*rdd.phase_binding();binding.validate(*actual,*rdd.parent());
    auto schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);binding.input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_take_ordered_computed_input";source.schema=schema;
    auto session=rdd.services()->open_compile_session();require(bool(session),"native TakeOrdered compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,binding.input_layout()->business_attributes(),source,*binder,NativeInputProjection::identity());
    plan.root=compile_native_take_ordered(connection,binding,std::move(plan.root),binder->GenerateTableIndex());
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    layout->validate_native(rdd,*plan.root,row_domain);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
    auto fragment=serialize_native_topn_fragment(connection,plan,binding.scope()==NativeTakeOrderedScope::Candidate?
        NativeTopNRole::Local:NativeTopNRole::Global);
    auto checked=finalize_native_task_fragment(fragment,{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
// Internal Single read has the actual Candidate's complete qualified layout,
// even when the original PP's final project drops keys or changes output width.
NativeRDDCompiledRegion compile_take_ordered_shuffle(const NativeShuffledRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    require(rdd.take_ordered_origin() && selection.inputs.size()==1 && selection.inputs[0].owner.get()==&rdd &&
        selection.inputs[0].boundary==rdd.region() && selection.inputs[0].role==NativeRDDRegionInputRole::Boundary,
        "native TakeOrdered Shuffle requires its exact actual read boundary");
    rdd.handle()->validate(rdd.dependency());
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    layout->validate(rdd,rdd.input_schema());
    require(!selection.inputs[0].storage_schema || *selection.inputs[0].storage_schema==rdd.input_schema(),
        "native TakeOrdered Shuffle cannot replace its sealed producer schema");
    NativeTaskSource source;source.port=1;source.identity="__native_take_ordered_shuffle_input";source.schema=rdd.input_schema();
    auto session=rdd.services()->open_compile_session();require(bool(session),"native TakeOrdered Shuffle compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,layout->business_attributes(),source,*binder,NativeInputProjection::identity());
    const auto row_domain=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,row_domain);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;auto output=layout->storage_schema();
    for(const auto &field:output)plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_fragment(connection,plan),{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
NativeRDDCompiledRegion compile_collect_phase(const NativeCollectLimitRDD &rdd,const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    const auto node=std::dynamic_pointer_cast<const e::CollectLimitExec>(rdd.region());
    require(node && selection.inputs.size()==1 && selection.inputs[0].owner==rdd.parent() &&
        selection.inputs[0].boundary==rdd.region()->children()[0],"native Collect requires its exact actual phase input owner");
    const auto &input=selection.inputs[0];
    require(input.role==(dynamic_cast<const NativeDataSourceRDD *>(input.owner.get())?
        NativeRDDRegionInputRole::SourceComputationOutput:NativeRDDRegionInputRole::Boundary),
        "native Collect requires its actual computed output input role");
    require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),"native Collect cutoff belongs to another query");
    rdd.phase_binding()->validate(*node,*rdd.parent());
    auto schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);
    rdd.phase_binding()->input_layout()->validate(*input.owner,schema);
    NativeTaskSource source;source.port=1;source.identity="__native_collect_computed_input";source.schema=schema;
    auto session=rdd.services()->open_compile_session();require(bool(session),"native Collect compile session unavailable");
    auto &connection=session->connection();auto binder=d::Binder::CreateBinder(*connection.context);
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,input.owner->region()->output(),source,*binder,NativeInputProjection::identity());
    plan.root=compile_native_collect_limit(*rdd.phase_binding(),std::move(plan.root));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    layout->validate_native(rdd,*plan.root,row_domain);plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=layout->storage_schema();for(const auto &field:output)plan.names.emplace_back(field.name);
    auto fragment=rdd.phase_binding()->scope()==NativeCollectLimitScope::Candidate?
        serialize_native_local_pipeline_fragment(connection,plan):serialize_native_fragment(connection,plan);
    auto checked=finalize_native_task_fragment(fragment,{source},std::move(output));
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
}
namespace {
enum class NativeRegionLineage { None, LocalSort, HashShuffle, FinalAggregate };
std::shared_ptr<const NativeShuffledRDD> final_hash_input(const NativeAggregateRDD &aggregate) {
    const auto &phase=aggregate.phase_binding();
    if(!phase || phase->phase()!=c::AggregateMode::Final || phase->group_input_ordinals().empty())return {};
    auto parent=std::shared_ptr<const NativeBatchRDD>(aggregate.parent());
    while(const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(parent)) {
        require(std::dynamic_pointer_cast<const e::SortExec>(narrow->region()) &&
            same_attributes(narrow->region()->output(),narrow->parent()->region()->output()),
            "native aggregate lineage requires actual ordering-only input wrappers");
        parent=narrow->parent();
    }
    const auto shuffle=std::dynamic_pointer_cast<const NativeShuffledRDD>(parent);
    if(!shuffle || !shuffle->hash_binding())return {};
    const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(shuffle->region()->output_partitioning());
    require(hash && shuffle->hash_binding()->input_ordinals()==phase->group_input_ordinals(),
        "native Final lineage grouping differs from its actual Hash Shuffle");
    shuffle->handle()->validate(shuffle->dependency());
    shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    return shuffle;
}
NativeRDDCompiledRegion compile_native_rdd_region_impl(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema,NativeRegionLineage lineage) {
    if(lineage==NativeRegionLineage::LocalSort) {
        const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(selection.root);
        const auto sort=narrow?std::dynamic_pointer_cast<const e::SortExec>(narrow->region()):nullptr;
        require(narrow && sort && !sort->global() && narrow->sort_binding(),
            "local Sort lineage requires its actual partition-local Sort RDD and binding");
    } else if(lineage==NativeRegionLineage::HashShuffle) {
        const auto shuffle=std::dynamic_pointer_cast<const NativeShuffledRDD>(selection.root);
        const auto hash=shuffle?std::dynamic_pointer_cast<const c::HashPartitioning>(shuffle->region()->output_partitioning()):nullptr;
        require(shuffle && hash && shuffle->hash_binding(),"Hash reader lineage requires actual Hash Shuffle binding");
        shuffle->handle()->validate(shuffle->dependency());
        shuffle->hash_binding()->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
    } else if(lineage==NativeRegionLineage::FinalAggregate) {
        const auto aggregate=std::dynamic_pointer_cast<const NativeAggregateRDD>(selection.root);
        require(aggregate && final_hash_input(*aggregate),"Final lineage requires its actual complete Hash input domain");
    }

    require(!selection.root || !native_coalesced_input(*selection.root),
        "native Coalesce compilation requires its actual grouped-source scope");
    require(!std::dynamic_pointer_cast<const NativeUnionRDD>(selection.root),
        "native Union compilation requires its actual branch or concatenation scope");
    if(const auto topk=std::dynamic_pointer_cast<const NativeTakeOrderedRDD>(selection.root))
        return compile_take_ordered_phase(*topk,selection,storage_schema);
    if(const auto shuffle=std::dynamic_pointer_cast<const NativeShuffledRDD>(selection.root); shuffle && shuffle->take_ordered_origin())
        return compile_take_ordered_shuffle(*shuffle,selection,storage_schema);
    if(const auto collect=std::dynamic_pointer_cast<const NativeCollectLimitRDD>(selection.root))
        return compile_collect_phase(*collect,selection,storage_schema);
    const auto local=std::dynamic_pointer_cast<const NativeLocalTableRDD>(selection.root);
    const auto range=std::dynamic_pointer_cast<const NativeRangeRDD>(selection.root);
    require(selection.root && ((local || range) ? selection.inputs.empty() : !selection.inputs.empty()) && selection.inputs.size()<=128,
        "native region selection requires its actual root and declared cutoffs");
    const auto &rdd=*selection.root;
    const auto window=dynamic_cast<const NativeWindowRDD *>(&rdd);
    if(window) {
        window->validate();
        if(window->window_binding()->hash_binding()) {
            const auto sorted=std::dynamic_pointer_cast<const NativeNarrowRDD>(window->parent());
            const auto shuffle=sorted?std::dynamic_pointer_cast<const NativeShuffledRDD>(sorted->parent()):nullptr;
            require(shuffle && selection.inputs.size()==1 && selection.inputs[0].owner==shuffle &&
                selection.inputs[0].boundary==rdd.region()->children().at(0)->children().at(0) &&
                selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
                *selection.inputs[0].storage_schema==shuffle->input_schema() &&
                shuffle->input_schema()==window->window_binding()->input_layout()->storage_schema(),
                "native Window requires its actual complete Hash Shuffle cutoff");
        } else require(selection.inputs.size()==1 && selection.inputs[0].owner==window->parent() &&
            selection.inputs[0].boundary==rdd.region()->children().at(0) &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==window->window_binding()->input_layout()->storage_schema(),
            "native Window requires its actual complete immediate parent computed cutoff");
    }
    const auto window_input=native_window_input(rdd);
    const bool upper_window=window_input && window_input!=&rdd;
    if(upper_window) {
        // The cut belongs to the final root clone, not the Window owner's
        // detached clone. Bind all common Window slots before upper P/F.
        auto cutoff=rdd.region();const NativeBatchRDD *current=&rdd;
        while(current!=window_input) {
            const auto narrow=dynamic_cast<const NativeNarrowRDD *>(current);
            require(narrow && cutoff->children().size()==1,
                "native Window consumer lost its actual physical lineage");
            cutoff=cutoff->children()[0];current=narrow->parent().get();
        }
        require(selection.inputs.size()==1 && selection.inputs[0].owner.get()==window_input &&
            selection.inputs[0].boundary==cutoff &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==native_rdd_task_output_schema(*window_input),
            "native Window consumer requires its actual complete common computed cutoff");
    }
    const auto union_rdd=native_union_input(rdd);
    if(union_rdd) {
        require(selection.inputs.size()==1 && selection.inputs[0].owner.get()==union_rdd &&
            selection.inputs[0].role==NativeRDDRegionInputRole::Boundary && selection.inputs[0].storage_schema &&
            *selection.inputs[0].storage_schema==native_rdd_task_output_schema(*union_rdd),
            "native Union consumer requires its actual complete common computed cutoff");
    }
    const bool ordered_local=std::any_of(selection.inputs.begin(),selection.inputs.end(),[](const auto &input) {
        return input.role==NativeRDDRegionInputRole::OrderedLocalInput;
    });
    if(ordered_local) {
        const auto narrow=dynamic_cast<const NativeNarrowRDD *>(&rdd);
        require(narrow && native_ordered_local_input_mapping(*narrow) && selection.inputs.size()==1 &&
            selection.inputs[0].owner==narrow->parent() && rdd.region()->children()[0]==selection.inputs[0].boundary,
            "ordered local selection requires its qualified actual immediate parent");
    }
    Correspondence allowed;collect_correspondence(selection.root,rdd.region(),allowed,false);
    std::unordered_set<const e::SparkPlan *> cutoffs;
    std::vector<NativeTaskSource> sources;
    std::vector<std::vector<uint32_t>> mappings;
    std::vector<NativeInputProjection> projections;
    for (size_t i=0;i<selection.inputs.size();++i) {
        const auto &input=selection.inputs[i];
        require(input.owner && input.boundary && cutoffs.insert(input.boundary.get()).second,
            "native region selection requires distinct physical cutoff identities");
        const auto occurrence=std::find_if(allowed.begin(),allowed.end(),[&](const auto &candidate) {
            return candidate.owner==input.owner && candidate.boundary==input.boundary;
        });
        require(occurrence!=allowed.end(), "native region cutoff is not the actual owner/physical child occurrence");
        require(input.owner->context()==rdd.context() && input.owner->services()==rdd.services(),
            "native region cutoff belongs to another query context/services");
        NativeTaskSource native;native.port=uint32_t(i+1);
        std::vector<uint32_t> mapping;
        require(input.role==NativeRDDRegionInputRole::Boundary || input.role==NativeRDDRegionInputRole::SourceComputationOutput || input.role==NativeRDDRegionInputRole::OrderedLocalInput,
            "native region input has an unknown boundary role");
        if (input.role==NativeRDDRegionInputRole::SourceComputationOutput ||
            (input.role==NativeRDDRegionInputRole::OrderedLocalInput && dynamic_cast<const NativeDataSourceRDD *>(input.owner.get()))) {
            const auto aggregate=dynamic_cast<const NativeAggregateRDD *>(&rdd);
            const auto narrow=dynamic_cast<const NativeNarrowRDD *>(&rdd);
            const bool selected_parent=(aggregate && aggregate->parent()==input.owner) ||
                (narrow && (std::dynamic_pointer_cast<const e::SortExec>(rdd.region()) ||
                    std::dynamic_pointer_cast<const e::BaseLimitExec>(rdd.region())) && narrow->parent()==input.owner) ||
                (ordered_local && input.role==NativeRDDRegionInputRole::OrderedLocalInput && narrow && narrow->parent()==input.owner);
            require(dynamic_cast<const NativeDataSourceRDD *>(input.owner.get()) && input.owner.get()!=selection.root.get() &&
                selected_parent && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary,
                "native Source output requires its selected immediate Sort/Aggregate/Limit parent");
            require(input.storage_schema && *input.storage_schema==native_rdd_task_output_schema(*input.owner),
                "native Source output cannot replace its complete positional schema");
            native.identity="__native_rdd_source_output";native.schema=*input.storage_schema;
            // The producer has already selected its physical columns. The
            // computation edge is identity-mapped, not its file-scan mapping.
        } else if (const auto source=dynamic_cast<const NativeDataSourceRDD *>(input.owner.get())) {
            native.identity=source->input()->table_name();native.schema=source->input()->definition().schema;
            mapping=source->output_to_source_column();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native source cutoff cannot replace its fixed schema");
        } else if (const auto shuffle=dynamic_cast<const NativeShuffledRDD *>(input.owner.get())) {
            shuffle->handle()->validate(shuffle->dependency());
            native.identity="__native_shuffle_input";native.schema=shuffle->input_schema();
            require(!input.storage_schema || *input.storage_schema==native.schema,
                "native Shuffle cutoff cannot replace its sealed schema");
        } else {
            require(input.owner.get()!=selection.root.get(), "native computed region cannot replace itself with an input proxy");
            const auto aggregate=dynamic_cast<const NativeAggregateRDD *>(&rdd);
            const bool immediate_aggregate_parent=aggregate && aggregate->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_aggregate=false;
            if(dynamic_cast<const NativeAggregateRDD *>(input.owner.get())) {
                auto local=rdd.region();
                while(local!=input.boundary && (std::dynamic_pointer_cast<const e::ProjectExec>(local) ||
                        std::dynamic_pointer_cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_aggregate=local==input.boundary;
            }
            const auto root_limit=std::dynamic_pointer_cast<const e::BaseLimitExec>(rdd.region());
            const auto limit_owner=dynamic_cast<const NativeNarrowRDD *>(&rdd);
            const bool immediate_limit_parent=root_limit && limit_owner && limit_owner->limit_binding() &&
                limit_owner->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_limit=false;
            const auto cutoff_limit=dynamic_cast<const NativeNarrowRDD *>(input.owner.get());
            if(cutoff_limit && cutoff_limit->limit_binding()) {
                auto local=rdd.region();
                while(local!=input.boundary && (std::dynamic_pointer_cast<const e::ProjectExec>(local) ||
                        std::dynamic_pointer_cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_limit=local==input.boundary;
            }
            const auto root_sort=std::dynamic_pointer_cast<const e::SortExec>(rdd.region());
            const auto root_narrow=dynamic_cast<const NativeNarrowRDD *>(&rdd);
            const bool immediate_sort_parent=root_sort && root_narrow && root_narrow->parent()==input.owner &&
                rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            const bool immediate_local_parent=input.role==NativeRDDRegionInputRole::OrderedLocalInput && ordered_local && root_narrow &&
                (std::dynamic_pointer_cast<const e::ProjectExec>(rdd.region()) || std::dynamic_pointer_cast<const e::FilterExec>(rdd.region())) &&
                root_narrow->parent()==input.owner && rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary;
            bool local_above_sort=false;
            if (std::dynamic_pointer_cast<const e::SortExec>(input.owner->region())) {
                auto local=rdd.region();
                while(local!=input.boundary && (std::dynamic_pointer_cast<const e::ProjectExec>(local) ||
                        std::dynamic_pointer_cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_sort=local==input.boundary;
            }
            bool local_above_topk=false;
            if(const auto topk=dynamic_cast<const NativeTakeOrderedRDD *>(input.owner.get())) {
                qualify_take_ordered_final_output(*topk);
                auto local=rdd.region();
                while(local!=input.boundary && (std::dynamic_pointer_cast<const e::ProjectExec>(local) ||
                        std::dynamic_pointer_cast<const e::FilterExec>(local)) && local->children().size()==1)
                    local=local->children()[0];
                local_above_topk=local==input.boundary;
                require(local_above_topk,"native TopK Final cutoff supports actual Project/Filter consumers only");
                require(rdd.region()->output_ordering().empty() || ordered_local,
                    "native TopK consumer ordering requires its qualified immediate input");
            }
            require(dynamic_cast<const NativeJoinRDD *>(input.owner.get()) || immediate_sort_parent || local_above_sort ||
                immediate_aggregate_parent || local_above_aggregate || immediate_limit_parent || local_above_limit || immediate_local_parent || local_above_topk ||
                (union_rdd && input.owner.get()==union_rdd) || (window && window->parent()==input.owner) ||
                (upper_window && input.owner.get()==window_input),
                "native computed cutoff is not an actual Join or selected Sort region boundary");
            native.identity="__native_rdd_region_input";
            native.schema=native_rdd_task_output_schema(*input.owner,input.storage_schema);
        }
        if(input.boundary->output().empty()) {
            const auto layout=native_rdd_output_layout(*input.owner,native.schema);
            require(layout.row_carrier_ordinal() && layout.business_to_storage().empty(),
                "zero-column input has no actual row-domain output layout");
            projections.push_back(NativeInputProjection::columns(layout.business_to_storage()));
        } else projections.push_back(mapping.empty()?NativeInputProjection::identity():NativeInputProjection::columns(mapping));
        validate_storage_schema(native.schema);sources.push_back(std::move(native));mappings.push_back(std::move(mapping));
    }
    auto compilation=rdd.services()->open_compile_session();
    require(bool(compilation),"native RDD compile session unavailable");
    auto &connection=compilation->connection();
    auto binder=d::Binder::CreateBinder(*connection.context);
    const auto qualify_sorts=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count(node.get()))return;
        if(const auto actual_window=std::dynamic_pointer_cast<const e::window::WindowExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Window has no actual RDD owner");
            const auto owner=std::dynamic_pointer_cast<const NativeWindowRDD>(actual->owner);
            require(owner && owner->window_binding(),"native Window has no immutable typed binding");
            owner->window_binding()->validate(*actual_window,*owner->parent());
            owner->window_binding()->revalidate(connection,*actual_window);
        }
        if(const auto aggregate=std::dynamic_pointer_cast<const e::aggregate::HashAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native aggregate has no actual RDD owner");
            const auto owner=std::dynamic_pointer_cast<const NativeAggregateRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native aggregate has no frozen phase binding");
            owner->phase_binding()->validate(*aggregate,owner->parent()->region()->output(),native_rdd_task_output_schema(*owner->parent()));
            owner->phase_binding()->revalidate(connection,*aggregate);
        }
        if(const auto aggregate=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort aggregate has no actual RDD owner");
            const auto owner=std::dynamic_pointer_cast<const NativeAggregateRDD>(actual->owner);
            require(owner && owner->phase_binding(),"native Sort aggregate has no frozen phase binding");
            owner->phase_binding()->validate(*aggregate,owner->parent()->region()->output(),native_rdd_task_output_schema(*owner->parent()));
            owner->phase_binding()->revalidate(connection,*aggregate);
        }
        if(const auto limit=std::dynamic_pointer_cast<const e::BaseLimitExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Limit has no actual RDD owner");
            const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(actual->owner);
            require(narrow && narrow->limit_binding(),"native Limit has no immutable phase binding");
            narrow->limit_binding()->validate(*limit,*narrow->parent());
        }
        if(const auto sort=std::dynamic_pointer_cast<const e::SortExec>(node)) {
            const auto actual=std::find_if(allowed.begin(),allowed.end(),[&](const auto &entry){return entry.boundary==node;});
            require(actual!=allowed.end(),"native Sort has no actual RDD owner");
            const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(actual->owner);
            require(narrow && narrow->sort_binding(),"native Sort has no frozen ordering certificate");
            narrow->sort_binding()->validate(*sort,narrow->parent()->region()->output(),native_rdd_task_output_schema(*narrow->parent()));
            narrow->sort_binding()->revalidate(connection,*sort);
        }
        for(const auto &child:node->children())self(self,child);
    };
    qualify_sorts(qualify_sorts,rdd.region());
    std::vector<NativeTaskInputBinding> bindings;
    for(size_t i=0;i<selection.inputs.size();++i) {
        const auto input=selection.inputs[i];const auto source=sources[i];const auto mapping=mappings[i];const auto projection=projections[i];
        bindings.push_back({input.boundary,[&,input,source,mapping,projection](d::Connection &target,const NativeTaskIndexAllocator &) {
            if (const auto scan=std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(input.boundary))
                return compile_native_scan_input(target,*scan,source,*binder,mapping);
            auto native=compile_native_boundary_input(target,input.boundary->output(),source,*binder,projection);
            if(ordered_local) {
                // Task proxies do not inherit an input stream's ordering. Like
                // the original TaskProxy OrderModifier, restore the actual
                // boundary order before evaluating its one Project/Filter.
                require(rdd.region()->children().size()==1 && rdd.region()->children()[0]==input.boundary,
                    "ordered local input must be its actual immediate child");
                const auto attributes=input.boundary->output();
                const auto ordering=input.boundary->output_ordering();
                require(!ordering.empty(),"ordered local computation has no actual input order");
                CatalystExpressionCompiler compiler(target,c::AttributeSeq(attributes));
                native->ResolveOperatorTypes();const auto columns=native->GetColumnBindings();
                d::vector<d::BoundOrderByNode> orders;
                for(const auto &key:ordering) {
                    const auto reference=std::dynamic_pointer_cast<const c::AttributeReference>(key->child());
                    const int32_t index=reference?c::AttributeSeq(attributes).index_of(reference->expr_id()):-1;
                    require(reference && index>=0 && size_t(index)<attributes.size() && same_key_reference(*reference,*attributes[size_t(index)]),
                        "ordered local boundary requires an unchanged actual attribute occurrence");
                    auto bound=compiler.compile_order(*compiler.bind_order(key));
                    require(bound.expression->GetExpressionClass()==d::ExpressionClass::BOUND_REF,
                        "ordered local boundary preparation rewrites its direct input slot");
                    const auto &slot=bound.expression->Cast<d::BoundReferenceExpression>();
                    require(slot.Index()==uint32_t(index) && slot.GetReturnType().EqualsIncludingCollation(attributes[size_t(index)]->data_type()) &&
                        size_t(index)<columns.size(),"ordered local boundary key/type differs from its actual input slot");
                    bound.expression=d::make_uniq<d::BoundColumnRefExpression>(slot.GetReturnType(),columns[size_t(index)]);
                    orders.push_back(std::move(bound));
                }
                auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));restored->children.push_back(std::move(native));
                restored->ResolveOperatorTypes();native=std::move(restored);
            }
            return native;
        }});
    }
    if (local) {
        const auto scan=local->scan();const auto count=local->slice_count();
        require(local->region()==scan && scan->rows() && native_local_relation_data(*scan->rows())==local->native_data() &&
            count==scan->row_count() && count>0 && local->leaf_node_default_parallelism()>0 &&
            std::min<uint64_t>(count,uint64_t(local->leaf_node_default_parallelism()))==1,
            "native LocalTableScan internal leaf facts differ from its actual owner");
        bindings.push_back({scan,[scan,count](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            return compile_native_local_table_scan(target,*scan,0,count,allocate());
        }});
    }
    if (range) {
        const auto node=range->range();const auto parts=range->partitions();
        require(node==range->region() && node->range()->num_slices() && *node->range()->num_slices()==1 &&
            node->num_slices()==1 && !node->is_empty_range() && parts->size()==1 &&
            std::dynamic_pointer_cast<const NativeRangeRDDPartition>(parts->front()) && parts->front()->index()==0,
            "native Range internal slice differs from its actual owner");
        const auto slice=parts->front();
        bindings.push_back({node,[node,slice](d::Connection &target,const NativeTaskIndexAllocator &allocate) {
            const auto seed=allocate(), parameters=allocate(), output=allocate();
            return compile_native_range(target,*node,slice->index(),{seed,parameters,output});
        }});
    }
    NativeTaskRegionOptions options;options.allocate_index=[&]{return binder->GenerateTableIndex();};
    NativeLogicalPlan plan;plan.root=compile_native_task_region(connection,rdd.region(),bindings,options);
    auto output_layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    const auto row_domain=retain_native_row_domains(plan.root,*binder);
    output_layout->validate_native(rdd,*plan.root,row_domain);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    auto output=output_layout->storage_schema();
    for(const auto &field:output)plan.names.emplace_back(field.name);
    bool composite_join=false, local_sort=false, global_sort=false, any_join=false;
    size_t local_limits=0,global_limits=0;
    const auto inspect=[&](const auto &self,const e::SparkPlan::Ptr &node)->void {
        if(cutoffs.count(node.get()))return;
        if(const auto join=std::dynamic_pointer_cast<const e::joins::ShuffledHashJoinExec>(node)) {
            any_join=true;composite_join|=join->left_keys().size()>1;
        }
        if(std::dynamic_pointer_cast<const e::GlobalLimitExec>(node))++global_limits;
        else if(std::dynamic_pointer_cast<const e::LocalLimitExec>(node))++local_limits;
        if(const auto sort=std::dynamic_pointer_cast<const e::SortExec>(node)) {
            local_sort|=!sort->global();global_sort|=sort->global();
        }
        for(const auto &child:node->children())self(self,child);
    };
    inspect(inspect,rdd.region());
    // A local Order has a real partition-local capability, distinct from the
    // default serializer's conservative single-domain Order classification.
    const bool root_global_limit=bool(std::dynamic_pointer_cast<const e::GlobalLimitExec>(rdd.region()));
    const bool root_local_limit=bool(std::dynamic_pointer_cast<const e::LocalLimitExec>(rdd.region()));
    require(!global_limits || (!root_local_limit && (!local_sort || global_sort || root_global_limit)),
        "selected local Sort/Limit requires its actual GlobalLimit computed cutoff");
    require(global_limits || local_limits<=1,"selected local Limit requires an actual preceding Limit cutoff");
    require(!local_limits || global_limits || (!any_join && !global_sort),
        "selected local Limit requires its actual preceding computed cutoff");
    const bool local_pipeline=!window && !global_limits && !global_sort && !any_join && (local_sort || local_limits || ordered_local);
    const auto window_hash=window?window->window_binding()->hash_binding():nullptr;
    auto fragment=lineage==NativeRegionLineage::LocalSort ? serialize_native_local_sort_lineage_fragment(connection,plan) :
        lineage==NativeRegionLineage::HashShuffle ? serialize_native_hash_lineage_fragment(connection,plan) :
        window_hash && window_hash->input_ordinals().size()>1 ? serialize_native_composite_window_fragment(connection,plan) :
        local_pipeline ? serialize_native_local_pipeline_fragment(connection,plan) :
        composite_join ? serialize_native_composite_join_fragment(connection,plan) : serialize_native_fragment(connection,plan);
    if(lineage==NativeRegionLineage::FinalAggregate)attach_native_aggregate_lineage(fragment,plan);
    if(window) {
        require(fragment.window && !fragment.window_frames && !fragment.composition && fragment.partitioning,
            "native Window fragment differs from its qualified complete capability");
        if(window_hash) {
            require(fragment.partitioning->scope==NativePartitionScope::HashWindow &&
                fragment.partitioning->keys.size()==window_hash->input_ordinals().size() && sources.size()==1,
                "native Window fragment lost its complete Hash partition tuple");
            const auto &contract=window_hash->hash().physical_contract();
            require(contract.key_types.size()==window_hash->input_ordinals().size(),
                "native Window Hash family lost its exact tuple types");
            for(size_t i=0;i<window_hash->input_ordinals().size();++i) {
                const auto ordinal=window_hash->input_ordinals()[i];const auto &key=fragment.partitioning->keys[i];
                require(key.port==sources[0].port && key.field==ordinal && ordinal<sources[0].schema.size() &&
                    decode_duckdb_type(sources[0].schema[ordinal].type).EqualsIncludingCollation(contract.key_types[i]),
                    "native Window codec partition key differs from its actual Hash occurrence/family");
            }
        } else require(fragment.partitioning->scope==NativePartitionScope::Single,
            "native Window fragment differs from its qualified complete Single capability");
    }
    // Ordinary local Partial phases precede the actual Hash writer. Their
    // grouping fields do not prove an inherited bucket layout. Keep the
    // native PartialAggregate capability without claiming retained Hash lineage.
    auto checked=finalize_native_task_fragment(fragment,sources,std::move(output));
    std::vector<NativeRDDTaskPortBinding> ports;
    for(size_t i=0;i<sources.size();++i)ports.push_back({uint32_t(i),sources[i].port});
    return {std::move(checked),sources.size()==1?sources.front().port:0,std::move(ports),std::move(output_layout)};
}
} // namespace
NativeRDDCompiledRegion compile_native_rdd_region(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::None);
}
NativeRDDCompiledRegion compile_native_local_sort_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::LocalSort);
}
NativeBatchRDD::IteratorPtr NativeBatchRDD::compute(const rdd::Partition &partition, TaskContext &task) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    if (dynamic_cast<const NativeLocalTableRDD *>(this) || dynamic_cast<const NativeRangeRDD *>(this)) {
        const auto parts=partitions();
        require(parts->size()==1 && parts->front().get()==&partition && partition.index()==0 && context->partition_id()==0,
            "native inputless leaf compute received a foreign partition/TaskContext");
        const auto task_services=std::dynamic_pointer_cast<const NativeRDDTaskServices>(services_);
        require(bool(task_services), "native inputless leaf compute requires actual task-local execution services");
        auto compiled=compile_native_rdd_region(*this);auto checked=std::move(compiled.computation);
        require(compiled.ports.empty() && compiled.source_port==0 && checked->fragment().sources.empty(),
            "native inputless leaf computation fabricated external inputs");
        auto unique_executor=task_services->create_executor(*context);
        require(bool(unique_executor), "native inputless leaf Task executor unavailable");
        auto executor=std::shared_ptr<DuckDBExecutor>(std::move(unique_executor));
        DuckDBPlan native{[checked](d::Connection &worker) {
            return restore_native_task(worker,checked->fragment(),{}, {},checked);
        }};
        context->add_task_completion_listener([task_services](TaskContext &) {});
        auto inner=task_backend::NativeTaskIterator::open(std::move(executor),native,std::move(context));
        return std::make_shared<InputlessNativeTaskIterator>(task_services,std::move(inner));
    }
    if(const auto window=native_window_input(*this)) {
        const auto parts=window->partitions();
        require(partition.index()>=0 && size_t(partition.index())<parts->size() &&
            parts->at(size_t(partition.index())).get()==&partition && context->partition_id()==partition.index(),
            "native Window compute received a foreign partition/TaskContext");
        throw std::logic_error("native Window compute requires actual selected Shuffle IO; use Worker EP execution");
    }
    if(const auto coalesced=native_coalesced_input(*this)) {
        (void)coalesced->actual_partition(partition);
        require(context->partition_id()==partition.index(),"native Coalesce partition differs from its actual TaskContext");
        throw std::logic_error("native Coalesce direct compute requires separate RDD/Task partition binding; use Worker EP execution");
    }
    if(const auto union_rdd=native_union_input(*this)) {
        (void)union_rdd->actual_partition(partition);
        require(context->partition_id()==partition.index(),"native Union partition differs from its actual TaskContext");
        // Spark delegates the original context to the actual parent iterator.
        // Native Source currently requires its own RDD index to equal Task ID;
        // do not invent a context or bypass that guard for a RangeDependency.
        throw std::logic_error("native Union direct compute requires separate RDD/Task partition binding; use Worker EP execution");
    }
    const auto inputs=task_inputs();
    if (inputs.size()!=1 || dynamic_cast<const NativeShuffledRDD *>(inputs.front().owner.get()))
        throw std::logic_error("native Shuffle RDD compute requires actual local Shuffle IO; use Worker EP execution");
    const auto &source = source_rdd();
    const auto partitions = source.partitions();
    require(partition.index() >= 0 && size_t(partition.index()) < partitions->size() &&
        partitions->at(size_t(partition.index())).get() == &partition, "native RDD compute received a foreign source partition");
    require(context->partition_id() == partition.index(), "native RDD partition differs from its TaskContext");
    const auto &selected = static_cast<const NativeSourceRDDPartition &>(partition);
    const auto task_services = std::dynamic_pointer_cast<const NativeRDDTaskServices>(services_);
    require(bool(task_services), "native RDD compute requires actual task-local execution services");
    // Local compute and EP compilation consume the same checked whole region.
    auto compiled = compile_native_rdd_region(*this);
    auto checked = std::move(compiled.computation);
    auto unique_executor = task_services->create_executor(*context);
    require(bool(unique_executor), "native RDD Task executor unavailable");
    auto executor = std::shared_ptr<DuckDBExecutor>(std::move(unique_executor));
    const auto uris = native_fixed_uri_input(*selected.input(), compiled.source_port);
    auto lease = task_services->open_input_lease(uris.selected_uris(), executor);
    require(bool(lease), "native RDD input lease unavailable");
    auto files = uris.resolve_locations([&](const std::string &uri) { return lease->resolve_selected_uri(uri); });
    DuckDBPlan native{[checked, files](d::Connection &worker) {
        return restore_native_task(worker, checked->fragment(), {files}, {}, checked);
    }};
    auto lifetime = std::make_shared<InputLifetime>();
    lifetime->services = task_services; lifetime->input = source.input(); lifetime->lease = std::move(lease);
    // Register before NativeTaskIterator's State listener. TaskContext's LIFO
    // order closes State first, including an interruption after resource creation
    // that throws from NativeTaskIterator::open before it returns an iterator.
    context->add_task_completion_listener([lifetime](TaskContext &) {});
    auto inner = task_backend::NativeTaskIterator::open(std::move(executor), native, std::move(context));
    return std::make_shared<LeasedNativeTaskIterator>(std::move(lifetime), std::move(inner));
}
namespace {
template<class T> execution::aggregate::AggregateExecRequest aggregate_request(const T &node) {
    return {node.required_child_distribution_expressions(),node.is_streaming(),node.num_shuffle_partitions(),
        node.grouping_expressions(),node.aggregate_expressions(),node.aggregate_attributes(),node.initial_input_buffer_offset(),
        node.result_expressions(),node.child()};
}
}
const e::SparkPlan &NativeAggregatePhaseBinding::actual_plan() const {
    return std::visit([](const auto &node) -> const e::SparkPlan & { return *node; },actual_);
}
NativeAggregatePhaseBinding::NativeAggregatePhaseBinding(d::Connection &connection,
        const e::aggregate::HashAggregateExec &node,const std::shared_ptr<NativeBatchRDD> &parent,Schema schema)
    : NativeAggregatePhaseBinding(connection,ActualNode{std::dynamic_pointer_cast<const e::aggregate::HashAggregateExec>(node.clone())},parent,std::move(schema)) {}
NativeAggregatePhaseBinding::NativeAggregatePhaseBinding(d::Connection &connection,
        const e::aggregate::SortAggregateExec &node,const std::shared_ptr<NativeBatchRDD> &parent,Schema schema)
    : NativeAggregatePhaseBinding(connection,ActualNode{std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(node.clone())},parent,std::move(schema)) {}
NativeAggregatePhaseBinding::NativeAggregatePhaseBinding(d::Connection &connection,
        ActualNode actual, const std::shared_ptr<NativeBatchRDD> &parent, Schema schema)
    : actual_(std::move(actual)),
      input_ordering_(actual_plan().required_child_ordering().at(0)), output_ordering_(actual_plan().output_ordering()),
      request_(std::visit([](const auto &value) { return aggregate_request(*value); }, actual_)), input_(parent->region()->output()), schema_(std::move(schema)),
      input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent,schema_))),
      phase_(c::AggregateMode::Partial) {
    const auto &node = actual_plan();
    require(!request_.is_streaming && !request_.aggregate_expressions.empty() && request_.aggregate_expressions.front(),
        "native aggregate RDD requires nonempty ordinary batch aggregate functions");
    require(request_.child->fast_equals(*parent->region()) && same_attributes(request_.child->output(),input_),
        "native aggregate RDD parent differs from actual physical child");
    require(e::exchange::ValidateRequirements::validate_node(node),"native aggregate RDD has unmet physical requirements");
    phase_=request_.aggregate_expressions.front()->mode();
    require(phase_==c::AggregateMode::Partial || phase_==c::AggregateMode::Final ||
        (is_sort_aggregate() && phase_==c::AggregateMode::Complete),
        is_sort_aggregate() ? "native Sort aggregate RDD requires Partial, Final or Complete" :
            "native aggregate RDD currently supports Partial or Final only");
    if (is_sort_aggregate()) {
        require(request_.grouping_expressions.size()==1 && parent->get_num_partitions()>0,
            "native SortAggregate requires one grouping key and a nonzero actual partition domain");
        require(c::SortOrder::ordering_satisfies(request_.child->output_ordering(),input_ordering_),
            "native SortAggregate input ordering is not satisfied");
    }
    c::AttributeSeq attributes(input_);
    for(const auto &group:request_.grouping_expressions) {
        const auto key=std::dynamic_pointer_cast<const c::AttributeReference>(group);
        require(key && key->deterministic(),"native aggregate RDD grouping requires actual scalar AttributeReference occurrences");
        const auto ordinal=attributes.index_of(key->expr_id());
        require(ordinal>=0 && same_key_reference(*key,*input_[size_t(ordinal)]),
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
        groups_.push_back(uint32_t(ordinal));
    }
    const auto output=node.output();
    for(size_t i=0;i<request_.aggregate_expressions.size();++i) {
        const auto &expression=request_.aggregate_expressions[i];
        require(expression && expression->mode()==phase_ && !expression->is_distinct(),
            "native aggregate RDD requires uniform ordinary certified phase functions");
        const auto function=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(expression->aggregate_function());
        require(function && !function->order_dependent(),"native aggregate RDD requires frozen order-independent native aggregate functions");
        const auto buffers=function->agg_buffer_attributes(), incoming=function->input_agg_buffer_attributes();
        require(buffers.size()==1 && incoming.size()==1,"native aggregate RDD requires one native state per function");
        auto state=qualify_native_aggregate_state(connection,*function);
        require(state && buffers[0]->data_type().EqualsIncludingCollation(state->state_type()) &&
            incoming[0]->data_type().EqualsIncludingCollation(state->state_type()),"native aggregate function buffer state identity differs");
        states_.push_back(std::move(state));function_input_buffers_.push_back(incoming[0]);
        if(phase_==c::AggregateMode::Partial) {
            const auto position=groups_.size()+i;
            require(position<output.size() && output[position]->expr_id()==incoming[0]->expr_id() &&
                output[position]->fast_equals(*incoming[0]),"native Partial output does not preserve its exact input buffer occurrence");
            outputs_.push_back(uint32_t(position));producer_buffers_.push_back(output[position]);
        } else if (phase_==c::AggregateMode::Final) {
            require(!expression->filter(),"native Final aggregate cannot retain input FILTER");
            const auto position=size_t(request_.initial_input_buffer_offset)+i;
            require(position<input_.size() && input_[position]->data_type().EqualsIncludingCollation(states_.back()->state_type()),
                "native Final input buffer offset or state identity differs");
            inputs_.push_back(uint32_t(position));producer_buffers_.push_back(input_[position]);
        }
    }
    if(phase_==c::AggregateMode::Partial) {
        require(!request_.required_child_distribution_expressions && request_.initial_input_buffer_offset==0 &&
            output.size()==groups_.size()+states_.size(),"native Partial requires original AggUtils state layout");
        for(size_t i=0;i<groups_.size();++i)
            require(output[i]->fast_equals(*request_.grouping_expressions[i]->to_attribute()),
                "native Partial output grouping identity differs");
    } else if (phase_==c::AggregateMode::Final) {
        auto shuffle_parent=parent;
        while (const auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(shuffle_parent)) {
            const auto source=sorted->parent();
            require(std::dynamic_pointer_cast<const e::SortExec>(sorted->region()) &&
                sorted->context()==source->context() && sorted->services()==source->services() &&
                same_attributes(sorted->region()->output(),source->region()->output()) &&
                native_rdd_task_output_schema(*sorted)==native_rdd_task_output_schema(*source) &&
                *sorted->region()->output_partitioning()==*source->region()->output_partitioning(),
                "native Final requires exact ordering-only input wrappers");
            const auto dependencies=sorted->dependencies();
            const auto dependency=dependencies->size()==1 ?
                std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) : nullptr;
            require(dependency && typeid(*dependency)==typeid(rdd::OneToOneDependency<d::DataChunk>) &&
                dependency->rdd_node()==source,"native Final Sort input lost its actual OneToOne dependency");
            const auto parts=sorted->partitions(), parent_parts=source->partitions();
            require(parts->size()==parent_parts->size(),"native Final Sort input changed its partition domain");
            for(size_t i=0;i<parts->size();++i)
                require(parts->at(i)==parent_parts->at(i) && parts->at(i)->index()==int32_t(i) &&
                    dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                    "native Final Sort input changed its actual parent partition mapping");
            shuffle_parent=source;
        }
        const auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(shuffle_parent);
        const auto partial=shuffle ? std::dynamic_pointer_cast<NativeAggregateRDD>(shuffle->parent()) :
            std::dynamic_pointer_cast<NativeAggregateRDD>(shuffle_parent);
        require(partial && partial->phase_binding()->phase()==c::AggregateMode::Partial,
            "native Final requires its actual Partial producer");
        if (!shuffle) {
            require(std::dynamic_pointer_cast<const c::SinglePartition>(parent->region()->output_partitioning()) &&
                std::dynamic_pointer_cast<const c::SinglePartition>(partial->region()->output_partitioning()),
                "native local Final requires actual prepared Single properties");
            const auto inputs=parent->partitions(), producer_parts=partial->partitions();
            require(inputs->size()==1 && producer_parts->size()==1 && inputs->at(0)==producer_parts->at(0) &&
                inputs->at(0)->index()==0,
                "native local Final requires exact Single Partial partition mapping");
            local_partial_=partial;
        }
        const auto &producer=*partial->phase_binding();
        require(request_.initial_input_buffer_offset==int32_t(groups_.size()) &&
            input_.size()==groups_.size()+states_.size() && producer.states().size()==states_.size() &&
            producer.group_input_ordinals().size()==groups_.size(),"native Final differs from complete Partial state layout");
        for(size_t i=0;i<groups_.size();++i)
            require(input_[groups_[i]]->expr_id()==partial->region()->output()[i]->expr_id() &&
                request_.grouping_expressions[i]->to_attribute()->expr_id()==input_[groups_[i]]->expr_id(),
                "native Final grouping identity/order differs from Partial producer");
        for(size_t i=0;i<states_.size();++i) {
            const auto position=producer.buffer_output_ordinals().at(i);
            require(position==inputs_[i] && producer.states()[i]->equals(*states_[i]) &&
                producer_buffers_[i]->fast_equals(*partial->region()->output()[position]),
                "native Final buffer occurrence differs from actual Partial state producer");
        }
        if (shuffle) {
            shuffle->handle()->validate(shuffle->dependency());
            if(groups_.empty() || (is_sort_aggregate() && std::dynamic_pointer_cast<const c::SinglePartition>(shuffle->region()->output_partitioning()))) {
                require(std::dynamic_pointer_cast<const c::SinglePartition>(shuffle->region()->output_partitioning()) &&
                    shuffle->get_num_partitions()==1 && !shuffle->hash_binding(),"native global Final requires actual Single Shuffle domain");
            } else {
                const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(shuffle->region()->output_partitioning());
                require(hash && shuffle->hash_binding() && shuffle->hash_binding()->input_ordinals()==groups_,
                    "native grouped Final requires complete qualified Hash grouping occurrences");
                shuffle->hash_binding()->validate(*hash,partial->region()->output(),shuffle->input_schema());
                for(size_t i=0;i<groups_.size();++i)
                    require(std::dynamic_pointer_cast<const c::AttributeReference>(input_[groups_[i]]) &&
                        shuffle->hash_binding()->matches_key(i,*std::static_pointer_cast<const c::AttributeReference>(input_[groups_[i]])),
                        "native Final Hash key identity differs");
            }
        }
    }
    if (phase_==c::AggregateMode::Complete) {
        require(is_sort_aggregate() && request_.initial_input_buffer_offset>=0 &&
            request_.required_child_distribution_expressions.has_value(),
            "native Complete requires the actual source Complete request");
        const auto partitioning=parent->region()->output_partitioning();
        if (std::dynamic_pointer_cast<const c::SinglePartition>(partitioning))
            require(parent->get_num_partitions()==1,"native Complete Single metadata differs from actual partition domain");
        else {
            const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(partitioning);
            require(hash && hash->num_partitions()==parent->get_num_partitions() &&
                hash->expressions().size()==groups_.size(),"native Complete requires actual complete Single/Hash grouping domain");
            for (size_t i=0;i<groups_.size();++i) require(hash->expressions()[i]->semantic_equals(*request_.grouping_expressions[i]),
                "native Complete Hash grouping identity differs");
        }
    }
    revalidate_actual(connection,node);
}
void NativeAggregatePhaseBinding::validate(const e::aggregate::HashAggregateExec &node,
        const e::SparkPlan::Attributes &input,const Schema &schema) const {
    require(!is_sort_aggregate(),"native Hash aggregate has a Sort phase certificate"); validate_actual(node,input,schema);
}
void NativeAggregatePhaseBinding::validate(const e::aggregate::SortAggregateExec &node,
        const e::SparkPlan::Attributes &input,const Schema &schema) const {
    require(is_sort_aggregate(),"native Sort aggregate has a Hash phase certificate"); validate_actual(node,input,schema);
}
void NativeAggregatePhaseBinding::validate_actual(const e::SparkPlan &node,
        const e::SparkPlan::Attributes &input,const Schema &schema) const {
    require(node.fast_equals(actual_plan()) && same_attributes(input,input_) && schema==schema_,
        "native aggregate phase differs from frozen actual request/input layout");
    require(input_layout_ && same_attributes(input_layout_->business_attributes(),input),
        "native aggregate input has no actual business/storage layout");
    input_layout_->validate(*input_layout_->owner(),schema);
    require(e::exchange::ValidateRequirements::validate_node(node),"native aggregate requirements changed after qualification");
    if(local_partial_) {
        const auto owner=input_layout_->owner();
        const auto current=owner->partitions(), producer=local_partial_->partitions();
        require(std::dynamic_pointer_cast<const c::SinglePartition>(owner->region()->output_partitioning()) &&
            std::dynamic_pointer_cast<const c::SinglePartition>(local_partial_->region()->output_partitioning()) &&
            current->size()==1 && producer->size()==1 && current->at(0)==producer->at(0),
            "native local Final Partial partition mapping changed after qualification");
    }
    if(is_sort_aggregate()) require(c::SortOrder::ordering_satisfies(node.children().at(0)->output_ordering(),input_ordering_),
        "native SortAggregate input ordering changed after qualification");
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection,const e::aggregate::HashAggregateExec &node) const {
    require(!is_sort_aggregate(),"native Hash aggregate has a Sort phase certificate"); revalidate_actual(connection,node);
}
void NativeAggregatePhaseBinding::revalidate(d::Connection &connection,const e::aggregate::SortAggregateExec &node) const {
    require(is_sort_aggregate(),"native Sort aggregate has a Hash phase certificate"); revalidate_actual(connection,node);
}
void NativeAggregatePhaseBinding::revalidate_actual(d::Connection &connection,const e::SparkPlan &node) const {
    require(node.fast_equals(actual_plan()),"native aggregate request changed after qualification");
    if(const auto hash=dynamic_cast<const e::aggregate::HashAggregateExec *>(&node))
        require(qualify_native_hash_aggregate(connection,aggregate_request(*hash))==hash->native_support(),
            "native aggregate Hash support changed after qualification");
    const auto request=std::visit([](const auto &value) { return aggregate_request(*value); },actual_);
    require(request.aggregate_expressions.size()==states_.size(),"native aggregate state width changed");
    for(size_t i=0;i<states_.size();++i) {
        const auto function=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(request.aggregate_expressions[i]->aggregate_function());
        require(bool(function),"native aggregate function changed after qualification");
        const auto incoming=function->input_agg_buffer_attributes();
        require(incoming.size()==1 && incoming[0]->fast_equals(*function_input_buffers_.at(i)),
            "native aggregate function input-buffer identity changed after qualification");
        states_[i]->revalidate(connection,*function);
    }
}
namespace {
NativeRDDCompiledRegion compile_native_aggregate_core_impl(const NativeAggregateRDD &rdd,
        const std::optional<Schema> &storage_schema,NativeRegionLineage lineage) {
    const auto actual=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate(),"native aggregate core requires actual SortAggregate phase proof");
    const auto input_schema=native_rdd_task_output_schema(*rdd.parent());
    phase->validate(*actual,rdd.parent()->region()->output(),input_schema);
    auto session=rdd.services()->open_compile_session();require(bool(session),"native aggregate core compile session unavailable");
    auto &connection=session->connection();phase->revalidate(connection,*actual);
    auto binder=d::Binder::CreateBinder(*connection.context);
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_input";source.schema=input_schema;
    auto input=compile_native_boundary_input(connection,rdd.parent()->region()->output(),source,*binder,
        NativeInputProjection::columns(phase->input_layout()->business_to_storage()));
    NativeLogicalPlan plan;
    plan.root=compile_native_aggregate_phase(connection,phase->request(),std::move(input),
        {binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex(),binder->GenerateTableIndex()},
        NativeAggregateDistinctInput::NoDistinct);
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto fragment=serialize_native_fragment(connection,plan);
    if(lineage==NativeRegionLineage::FinalAggregate) {
        require(bool(final_hash_input(rdd)),"native aggregate core lineage requires its actual complete Hash input");
        attach_native_aggregate_lineage(fragment,plan);
    }
    auto checked=finalize_native_task_fragment(fragment,{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
} // namespace
NativeRDDCompiledRegion compile_native_aggregate_core(const NativeAggregateRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    return compile_native_aggregate_core_impl(rdd,storage_schema,NativeRegionLineage::None);
}
NativeRDDCompiledRegion compile_native_keyed_chain_lineage(const NativeRDDRegionSelection &selection,
        const std::optional<Schema> &storage_schema) {
    if(std::dynamic_pointer_cast<const NativeShuffledRDD>(selection.root))
        return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::HashShuffle);
    const auto aggregate=std::dynamic_pointer_cast<const NativeAggregateRDD>(selection.root);
    require(aggregate && final_hash_input(*aggregate),"keyed chain lineage requires actual Hash reader or grouped Final");
    if(aggregate->phase_binding()->is_sort_aggregate()) {
        require(selection.inputs.empty(),"SortAggregate core lineage uses only its own certified parent/layout");
        return compile_native_aggregate_core_impl(*aggregate,storage_schema,NativeRegionLineage::FinalAggregate);
    }
    return compile_native_rdd_region_impl(selection,storage_schema,NativeRegionLineage::FinalAggregate);
}
NativeRDDCompiledRegion compile_native_aggregate_output_sort(const NativeAggregateRDD &rdd,
        const std::optional<Schema> &storage_schema) {
    const auto actual=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(rdd.region());
    const auto &phase=rdd.phase_binding();
    require(actual && phase && phase->is_sort_aggregate() && !phase->output_ordering().empty(),
        "native aggregate output Sort requires its actual nonempty declared order");
    phase->validate(*actual,rdd.parent()->region()->output(),native_rdd_task_output_schema(*rdd.parent()));
    auto session=rdd.services()->open_compile_session();require(bool(session),"native aggregate output Sort compile session unavailable");
    auto &connection=session->connection();phase->revalidate(connection,*actual);
    auto binder=d::Binder::CreateBinder(*connection.context);
    auto layout=std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(rdd,storage_schema));
    NativeTaskSource source;source.port=1;source.identity="__native_sort_aggregate_core";source.schema=layout->storage_schema();
    NativeLogicalPlan plan;
    plan.root=compile_native_boundary_input(connection,layout->business_attributes(),source,*binder,
        NativeInputProjection::columns(layout->business_to_storage()));
    const auto sort=std::make_shared<e::SortExec>(phase->output_ordering(),false,rdd.region());
    plan.root=compile_native_sort(connection,*sort,std::move(plan.root));
    const auto proof=retain_native_row_domains(plan.root,*binder);layout->validate_native(rdd,*plan.root,proof);
    plan.root->ResolveOperatorTypes();plan.types=plan.root->types;
    for(const auto &field:layout->storage_schema())plan.names.emplace_back(field.name);
    auto checked=finalize_native_task_fragment(serialize_native_local_pipeline_fragment(connection,plan),{source},layout->storage_schema());
    return {std::move(checked),1,{{0,1}},std::move(layout)};
}
NativeAggregateRDD::NativeAggregateRDD(std::shared_ptr<NativeBatchRDD> parent,e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services,std::shared_ptr<const NativeAggregatePhaseBinding> binding)
    : NativeBatchRDD(parent ? parent->context() : nullptr,parent_dependency(parent),std::move(detached),std::move(services)),
      parent_(std::move(parent)),binding_(std::move(binding)) {
    const auto hash=std::dynamic_pointer_cast<const e::aggregate::HashAggregateExec>(region());
    const auto sort=std::dynamic_pointer_cast<const e::aggregate::SortAggregateExec>(region());
    require((hash || sort) && binding_ && this->services()==parent_->services(),"native aggregate RDD requires its actual same-query phase owner");
    if(hash)binding_->validate(*hash,parent_->region()->output(),native_rdd_task_output_schema(*parent_));
    else binding_->validate(*sort,parent_->region()->output(),native_rdd_task_output_schema(*parent_));
}

NativeSparkPlanRDDBackend::NativeSparkPlanRDDBackend(std::shared_ptr<const NativeRDDPlanningServices> services,
        std::shared_ptr<const NativePartitionCoalescer> coalescer)
    : services_(std::move(services)), context_(services_ ? services_->spark_context() : nullptr),
      coalescer_(coalescer?std::move(coalescer):std::make_shared<NativeContiguousPartitionCoalescer>()) {
    require(bool(services_) && bool(context_), "native RDD backend requires real planning services and SparkContext");
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::coalesce(
        std::shared_ptr<const e::CoalesceExec> node,BatchRDDPtr input) const {
    require(bool(node),"native Coalesce requires its actual CoalesceExec");
    auto parent=std::dynamic_pointer_cast<NativeBatchRDD>(input);
    qualify_coalesce_input(*node,parent,services_,context_);
    auto groups=coalescer_->coalesce(node->num_partitions(),*parent->partitions());
    return std::shared_ptr<NativeCoalescedRDD>(new NativeCoalescedRDD(std::move(parent),node->clone(),services_,std::move(groups)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::union_all(
        std::shared_ptr<const e::UnionExec> node,std::vector<BatchRDDPtr> parents) const {
    require(bool(node),"native Union requires its actual UnionExec");
    std::vector<std::shared_ptr<NativeBatchRDD>> native;
    for(auto &parent:parents)native.push_back(std::dynamic_pointer_cast<NativeBatchRDD>(parent));
    qualify_union_inputs(*node,native,services_,context_);
    return std::shared_ptr<NativeUnionRDD>(new NativeUnionRDD(std::move(native),node->clone(),services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::range(std::shared_ptr<const e::RangeExec> node) const {
    require(bool(node),"native Range backend requires its actual physical node");
    return std::shared_ptr<NativeRangeRDD>(new NativeRangeRDD(context_,node->clone(),services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::local_table_scan(std::shared_ptr<const e::LocalTableScanExec> node) const {
    require(bool(node), "native LocalTableScan backend requires its actual physical node");
    return std::shared_ptr<NativeLocalTableRDD>(new NativeLocalTableRDD(context_,node->clone(),services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::data_source(
        std::shared_ptr<const e::datasources::v2::BatchScanExec> scan) const {
    require(bool(scan), "native RDD backend requires its physical Scan");
    const auto table = std::dynamic_pointer_cast<const NativeQueryTable>(scan->table());
    require(bool(table), "native source RDD requires its actual fixed-source Table");
    // This public execution entry may be used without Optimizer. A same-schema
    // generic Scan must not substitute another source's typed partitions.
    validate_native_fixed_scan(*scan->scan(), table->relation());
    const auto inputs = scan->input_partitions();
    return std::shared_ptr<NativeDataSourceRDD>(new NativeDataSourceRDD(context_, scan->clone(), inputs, services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::narrow(const e::SparkPlan::Ptr &node, BatchRDDPtr parent, std::shared_ptr<const NativeSortBinding> sort_binding, std::shared_ptr<const NativeLimitBinding> limit_binding) const {
    auto native = std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    const auto topk=dynamic_cast<const NativeTakeOrderedRDD *>(native.get());
    const auto coalesced=native?native_coalesced_input(*native):nullptr;
    const auto union_rdd=native?native_union_input(*native):nullptr;
    const auto window=native?native_window_input(*native):nullptr;
    if(window) {
        require(node && (std::dynamic_pointer_cast<const e::ProjectExec>(node) ||
            std::dynamic_pointer_cast<const e::FilterExec>(node)) && !sort_binding && !limit_binding,
            "native Window supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Window requires deterministic Project/Filter consumers");
    }
    if(union_rdd) {
        require(node && (std::dynamic_pointer_cast<const e::ProjectExec>(node) ||
            std::dynamic_pointer_cast<const e::FilterExec>(node)),
            "native Union supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Union requires deterministic Project/Filter consumers");
    }
    if(coalesced) {
        require(node && (std::dynamic_pointer_cast<const e::ProjectExec>(node) ||
            std::dynamic_pointer_cast<const e::FilterExec>(node)),
            "native Coalesce supports actual Project/Filter consumers only");
        for(const auto &expression:node->expressions())require(expression && expression->deterministic(),
            "native Coalesce requires deterministic Project/Filter consumers");
    }
    if(topk) {
        require(node && (std::dynamic_pointer_cast<const e::ProjectExec>(node) ||
            std::dynamic_pointer_cast<const e::FilterExec>(node)),
            "native TopK Final supports actual Project/Filter consumers only");
        qualify_take_ordered_final_output(*topk);
    }
    require(bool(node) && bool(native) &&
        (dynamic_cast<NativeDataSourceRDD *>(native.get()) || dynamic_cast<NativeNarrowRDD *>(native.get()) ||
         dynamic_cast<NativeShuffledRDD *>(native.get()) || dynamic_cast<NativeJoinRDD *>(native.get()) || dynamic_cast<NativeAggregateRDD *>(native.get()) || topk || coalesced || union_rdd || window) && native->services() == services_ && native->context() == context_,
        "native narrow backend requires its real same-query parent RDD");
    return std::shared_ptr<NativeNarrowRDD>(new NativeNarrowRDD(std::move(native), node->clone(), services_,std::move(sort_binding),std::move(limit_binding)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::project(std::shared_ptr<const e::ProjectExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::filter(std::shared_ptr<const e::FilterExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sort(
        std::shared_ptr<const e::SortExec> node, BatchRDDPtr parent) const {
    require(bool(node), "native Sort backend requires its actual physical Sort");
    // Source SortExec.mapPartitionsInternal uses preservesPartitioning=false.
    // This RDD remains ordinary OneToOne metadata; physical partition/order
    // properties still belong to SortExec. No Range family is installed here.
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(native && native->context()==context_ && native->services()==services_ &&
        node->child()->fast_equals(*native->region()) && same_attributes(node->child()->output(),native->region()->output()),
        "native Sort requires its actual same-query parent");
    require(!node->global() || (std::dynamic_pointer_cast<const c::SinglePartition>(node->child()->output_partitioning()) &&
        native->get_num_partitions()==1 && node->child()->output_partitioning()->satisfies(*node->required_child_distribution()[0])),
        "native global Sort requires its already prepared single input domain; Range Shuffle is not installed");
    auto session=services_->open_compile_session();
    require(bool(session),"native Sort metadata compile session unavailable");
    auto binding=std::shared_ptr<const NativeSortBinding>(new NativeSortBinding(session->connection(),*node,native_rdd_task_output_schema(*native)));
    return narrow(std::move(node),std::move(parent),std::move(binding));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::shuffle_exchange(
        std::shared_ptr<const e::exchange::ShuffleExchangeExec> node, BatchRDDPtr parent) const {
    auto native = std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(bool(node) && bool(native) &&
        (dynamic_cast<NativeDataSourceRDD *>(native.get()) || dynamic_cast<NativeNarrowRDD *>(native.get()) ||
         dynamic_cast<NativeShuffledRDD *>(native.get()) || dynamic_cast<NativeJoinRDD *>(native.get()) || dynamic_cast<NativeAggregateRDD *>(native.get())) && native->services() == services_ && native->context() == context_,
        "native Gather requires its actual same-query parent RDD");
    const auto single=std::dynamic_pointer_cast<const c::SinglePartition>(node->output_partitioning());
    const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(node->output_partitioning());
    require(single || hash,"native Shuffle requires SinglePartition or qualified HashPartitioning");
    require(node->child()->fast_equals(*native->region()) && same_attributes(node->output(),native->region()->output()),
        "native Gather parent does not match physical input");
    const auto schema=native_rdd_task_output_schema(*native); // qualify before registration
    std::shared_ptr<const NativeHashShuffleBinding> binding;
    if (hash) binding=std::shared_ptr<const NativeHashShuffleBinding>(new NativeHashShuffleBinding(*hash,native->region()->output(),schema));
    NativeBatchShuffleDependency::Options roles;
    roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    // Explicit absent native IO roles are declarations, not fake serializers.
    rdd::Partitioner::Ptr partitioner=hash ? rdd::Partitioner::Ptr(std::make_shared<rdd::PartitionIdPassthrough>(hash->num_partitions())) :
        rdd::Partitioner::Ptr(std::make_shared<rdd::ConstantPartitioner>());
    auto dependency = NativeBatchShuffleDependency::create(native, std::move(partitioner), roles);
    return std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(native,node->clone(),std::move(dependency),services_,std::move(binding)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::shuffled_hash_join(
        std::shared_ptr<const e::joins::ShuffledHashJoinExec> node, BatchRDDPtr left, BatchRDDPtr right) const {
    auto l=std::dynamic_pointer_cast<NativeShuffledRDD>(left),r=std::dynamic_pointer_cast<NativeShuffledRDD>(right);
    require(node && l && r && l->context()==context_ && r->context()==context_ &&
        l->services()==services_ && r->services()==services_, "native Join backend requires actual same-query Hash Shuffle RDDs");
    qualify_join(*node,l,r);
    return std::shared_ptr<NativeJoinRDD>(new NativeJoinRDD(std::move(l),std::move(r),node->clone(),services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::hash_aggregate(
        std::shared_ptr<const e::aggregate::HashAggregateExec> node,BatchRDDPtr parent) const {
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(node && native && native->context()==context_ && native->services()==services_,
        "native aggregate backend requires its actual same-query parent RDD");
    auto session=services_->open_compile_session();
    require(bool(session),"native aggregate metadata compile session unavailable");
    auto binding=std::shared_ptr<const NativeAggregatePhaseBinding>(new NativeAggregatePhaseBinding(
        session->connection(),*node,native,native_rdd_task_output_schema(*native)));
    return std::shared_ptr<NativeAggregateRDD>(new NativeAggregateRDD(native,node->clone(),services_,std::move(binding)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::sort_aggregate(
        std::shared_ptr<const e::aggregate::SortAggregateExec> node,BatchRDDPtr parent) const {
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(node && native && native->context()==context_ && native->services()==services_,
        "native Sort aggregate backend requires its actual same-query parent RDD");
    auto session=services_->open_compile_session();
    require(bool(session),"native Sort aggregate metadata compile session unavailable");
    auto binding=std::shared_ptr<const NativeAggregatePhaseBinding>(new NativeAggregatePhaseBinding(
        session->connection(),*node,native,native_rdd_task_output_schema(*native)));
    return std::shared_ptr<NativeAggregateRDD>(new NativeAggregateRDD(native,node->clone(),services_,std::move(binding)));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::collect_limit(
        std::shared_ptr<const e::CollectLimitExec> node,BatchRDDPtr parent) const {
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(node && native && native->services()==services_ && native->context()==context_,
        "native Collect requires its actual same-query parent RDD");
    require(node->offset()>=0 && ((node->limit()>0 && node->offset()<=node->limit()) ||
        (node->limit()==-1 && node->offset()>0)),"native Collect bounds are outside this increment");
    require_collect_child(*node,*native);
    require(!node->output().empty() && native->get_num_partitions()>0,"native Collect requires nonempty partition and business domains");
    const auto phase=[&](NativeCollectLimitScope scope,const std::shared_ptr<NativeBatchRDD> &input) {
        auto binding=std::shared_ptr<const NativeCollectLimitBinding>(new NativeCollectLimitBinding(*node,scope,input));
        return std::shared_ptr<NativeCollectLimitRDD>(new NativeCollectLimitRDD(input,node->clone(),services_,std::move(binding)));
    };
    if(native->get_num_partitions()==1)return phase(NativeCollectLimitScope::Final,native);
    if(node->limit()>0)native=phase(NativeCollectLimitScope::Candidate,native);
    NativeBatchShuffleDependency::Options roles;roles.serializer=std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor=std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    auto dependency=NativeBatchShuffleDependency::create(native,std::make_shared<rdd::ConstantPartitioner>(),roles);
    auto shuffle=std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(native,node->clone(),std::move(dependency),services_,{},std::dynamic_pointer_cast<const e::CollectLimitExec>(node->clone())));
    return phase(NativeCollectLimitScope::Final,shuffle);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::take_ordered(
        std::shared_ptr<const e::TakeOrderedAndProjectExec> node,BatchRDDPtr parent) const {
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(node && native && native->services()==services_ && native->context()==context_,
        "native TakeOrdered requires its actual same-query parent RDD");
    (void)take_ordered_bounds(*node,NativeTakeOrderedScope::Candidate);
    require_take_ordered_child(*node,*native);
    require(!node->child()->output().empty() && !node->output().empty() && native->get_num_partitions()>0,
        "native TakeOrdered requires nonempty partition and business domains");
    auto session=services_->open_compile_session();require(bool(session),"native TakeOrdered compile session unavailable");
    const auto phase=[&](NativeTakeOrderedScope scope,const std::shared_ptr<NativeBatchRDD> &input) {
        auto binding=std::shared_ptr<const NativeTakeOrderedBinding>(new NativeTakeOrderedBinding(session->connection(),*node,scope,input));
        return std::shared_ptr<NativeTakeOrderedRDD>(new NativeTakeOrderedRDD(input,node->clone(),services_,std::move(binding)));
    };
    if(native->get_num_partitions()==1)return phase(NativeTakeOrderedScope::Final,native);
    native=phase(NativeTakeOrderedScope::Candidate,native);
    NativeBatchShuffleDependency::Options roles;roles.serializer=std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor=std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    auto dependency=NativeBatchShuffleDependency::create(native,std::make_shared<rdd::ConstantPartitioner>(),roles);
    auto shuffle=std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(native,node->clone(),std::move(dependency),services_,{},
        std::dynamic_pointer_cast<const e::TakeOrderedAndProjectExec>(node->clone())));
    return phase(NativeTakeOrderedScope::Final,shuffle);
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::limit(
        std::shared_ptr<const e::BaseLimitExec> node,BatchRDDPtr parent) const {
    auto native=std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(node && native && native->context()==context_ && native->services()==services_,
        "native Limit backend requires its actual same-query parent RDD");
    auto binding=std::shared_ptr<const NativeLimitBinding>(new NativeLimitBinding(*node,native));
    return narrow(std::move(node),std::move(parent),{},std::move(binding));
}
} // namespace cspark
