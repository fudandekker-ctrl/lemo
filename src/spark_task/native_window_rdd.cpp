#include "cspark/spark_task/native_window_rdd.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/native_planning/catalyst_ranking_window.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/rdd/dependency.hpp"
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/planner/operator/logical_order.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>

namespace cspark {
namespace {
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i=0;i<left.size();++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
void direct_orders(const c::SortOrder::Ordering &orders, const e::SparkPlan::Attributes &input) {
    const c::AttributeSeq attributes(input);
    for (const auto &order : orders) {
        require(bool(order) && order->same_order_expressions().empty(),
            "native Window requires ordinary direct ordering keys");
        const auto reference=std::dynamic_pointer_cast<const c::AttributeReference>(order->child());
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
    require(!node.window_expressions().empty() && !node.order_spec().empty(),
        "native Window first profile requires ordered ranking");
    require(node.child() && !node.child()->output().empty() &&
        (node.partition_spec().empty()?bool(dynamic_cast<const c::SinglePartition *>(node.child()->output_partitioning().get())):
            bool(dynamic_cast<const c::HashPartitioning *>(node.child()->output_partitioning().get()))) &&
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
        const auto attribute=std::dynamic_pointer_cast<const c::AttributeReference>(key);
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
        const auto alias=std::dynamic_pointer_cast<const c::Alias>(named);
        const auto expression=alias?std::dynamic_pointer_cast<const c::WindowExpression>(alias->child()):nullptr;
        const auto function=expression?std::dynamic_pointer_cast<const c::RankingWindowFunction>(expression->window_function()):nullptr;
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
        const auto frame=std::dynamic_pointer_cast<const c::SpecifiedWindowFrame>(expression->window_spec()->frame_specification());
        require(frame && frame->frame_type()==c::RowFrame &&
            dynamic_cast<const c::UnboundedPreceding *>(frame->lower().get()) &&
            dynamic_cast<const c::CurrentRow *>(frame->upper().get()),
            "native Window first profile requires the analyzed ranking ROWS frame");
        require(std::find(ids.begin(),ids.end(),alias->expr_id())==ids.end(),
            "native Window result identity shadows an actual input/result");
        ids.push_back(alias->expr_id());
    }
}
std::shared_ptr<const NativeHashShuffleBinding> parent_scope(const e::window::WindowExec &node, const NativeBatchRDD &parent) {
    metadata(node);
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        parent.get_num_partitions()>0 && parent.partitions()->size()==size_t(parent.get_num_partitions()),
        "native Window differs from its actual complete parent domain");
    const auto sorted=dynamic_cast<const NativeNarrowRDD *>(&parent);
    const auto sort=std::dynamic_pointer_cast<const e::SortExec>(parent.region());
    require(sorted && sort && sorted->sort_binding() && !sorted->limit_binding(),
        "native Window first profile requires its actual qualified Sort parent");
    sorted->sort_binding()->validate(*sort,sorted->parent()->region()->output(),native_rdd_task_output_schema(*sorted->parent()));
    const auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(sorted->parent());
    const auto exchange=shuffle?std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(shuffle->region()):nullptr;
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
    require(dependency && dependency->rdd()==sorted->parent(),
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
        require(dynamic_cast<const c::SinglePartition *>(exchange->output_partitioning().get()) &&
            parts->size()==1 && !shuffle->hash_binding(),
            "native Window global ranking requires original Single Shuffle");
    } else {
        const auto hash=std::dynamic_pointer_cast<const c::HashPartitioning>(exchange->output_partitioning());
        const auto binding=shuffle->hash_binding();
        require(hash && binding && size_t(hash->num_partitions())==parts->size() &&
            dynamic_cast<const rdd::PartitionIdPassthrough *>(shuffle->dependency()->partitioner().get()),
            "native Window partitioned ranking requires original Hash Shuffle");
        binding->validate(*hash,shuffle->parent()->region()->output(),shuffle->input_schema());
        require(binding->input_ordinals().size()==node.partition_spec().size(),
            "native Window requires exact complete ordered Hash partition tuple");
        for(size_t i=0;i<node.partition_spec().size();++i) {
            const auto key=std::dynamic_pointer_cast<const c::AttributeReference>(node.partition_spec()[i]);
            require(key && key->expr_id()==binding->key_expr_ids()[i] && binding->matches_key(i,*key),
                "native Window partition key differs from exact Hash input occurrence");
        }
    }
    std::shared_ptr<const NativeBatchRDD> source=shuffle->parent();
    while (const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(source)) {
        const auto pp=narrow->region();
        require((dynamic_cast<const e::ProjectExec *>(pp.get()) || dynamic_cast<const e::FilterExec *>(pp.get())) &&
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
            dependency && dependency->rdd()==actual_parent && *narrow->partitions()==*actual_parent->partitions(),
            "native Window input mixes actual child/domain/context/services");
        for(size_t i=0;i<narrow->partitions()->size();++i)
            require(dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
                "native Window input changed its actual fixed-source partition index");
        source=actual_parent;
    }
    require(dynamic_cast<const NativeDataSourceRDD *>(source.get()) && source->get_num_partitions()>0 &&
        source->context()==parent.context() && source->services()==parent.services(),
        "native Window first input requires its actual positive fixed-source domain");
    return shuffle->hash_binding();
}
}
NativeWindowBinding::NativeWindowBinding(d::Connection &connection, const e::window::WindowExec &node,
        std::shared_ptr<const NativeBatchRDD> parent)
    : actual_(std::dynamic_pointer_cast<const e::window::WindowExec>(node.clone())),
      input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent))),
      hash_binding_(parent_scope(node,*parent)) {
    validate(node,*parent);
    revalidate(connection,node);
}
void NativeWindowBinding::validate(const e::window::WindowExec &node, const NativeBatchRDD &parent) const {
    require(actual_ && input_layout_->owner().get()==&parent && node.fast_equals(*actual_),
        "native Window immutable actual plan/parent differs");
    require(parent_scope(node,parent)==hash_binding_,"native Window Hash binding differs from its actual immutable owner");
    input_layout_->validate(parent,native_rdd_task_output_schema(parent));
}
void NativeWindowBinding::revalidate(d::Connection &connection, const e::window::WindowExec &node) const {
    validate(node,*input_layout_->owner());
    const auto sorted=std::dynamic_pointer_cast<const NativeNarrowRDD>(input_layout_->owner());
    sorted->sort_binding()->revalidate(connection,*std::dynamic_pointer_cast<const e::SortExec>(node.child()));
    const c::AttributeSeq input(node.child()->output());
    for (const auto &named : node.window_expressions()) {
        const auto alias=std::dynamic_pointer_cast<const c::Alias>(named);
        const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
        (void)compile_native_ranking_window_expression(connection,*expression,input);
    }
}
NativeWindowRDD::NativeWindowRDD(std::shared_ptr<NativeBatchRDD> parent, e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services, std::shared_ptr<const NativeWindowBinding> binding)
    : NativeBatchRDD(parent?parent->context():nullptr,
        parent?Dependencies{std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(parent)}:Dependencies{},
        std::move(detached),std::move(services)),parent_(std::move(parent)),binding_(std::move(binding)) {
    validate();
}
void NativeWindowRDD::validate() const {
    const auto node=std::dynamic_pointer_cast<const e::window::WindowExec>(region());
    require(node && parent_ && binding_ && services()==parent_->services() && context()==parent_->context(),
        "native Window requires its actual same-query binding/parent");
    binding_->validate(*node,*parent_);
    const auto deps=dependencies();
    const auto dependency=deps->size()==1?std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(deps->front()):nullptr;
    const auto parts=partitions();
    require(dependency && dependency->rdd()==parent_ && *parts==*parent_->partitions(),
        "native Window lost its complete actual OneToOne domain");
    for(size_t i=0;i<parts->size();++i)
        require(parts->at(i)->index()==int32_t(i) && dependency->get_parents(int32_t(i))==std::vector<int32_t>{int32_t(i)},
            "native Window changed its actual bucket partition mapping");
}
std::vector<NativeRDDTaskInput> NativeWindowRDD::task_inputs() const {
    validate();
    if(binding_->hash_binding()) {
        // HashWindow must read the real Shuffle directly. The native body
        // retains actual inner Sort + Window + full output Order together;
        // no keyed Narrow edge or new distribution authority is introduced.
        const auto sorted=std::dynamic_pointer_cast<NativeNarrowRDD>(parent_);
        return {{region()->children().at(0)->children().at(0),sorted->parent()}};
    }
    return {{region()->children().at(0),parent_}};
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::window(
        std::shared_ptr<const e::window::WindowExec> node, BatchRDDPtr input) const {
    const auto parent=std::dynamic_pointer_cast<NativeBatchRDD>(input);
    require(node && parent && parent->context()==context_ && parent->services()==services_,
        "native Window backend requires its actual same-query child RDD");
    parent_scope(*node,*parent);
    auto session=services_->open_compile_session();
    require(bool(session),"native Window metadata compile session unavailable");
    auto binding=std::shared_ptr<const NativeWindowBinding>(new NativeWindowBinding(session->connection(),*node,parent));
    return std::shared_ptr<NativeWindowRDD>(new NativeWindowRDD(parent,node->clone(),services_,std::move(binding)));
}
d::unique_ptr<d::LogicalOperator> compile_native_window(d::Connection &connection,
        const e::window::WindowExec &node, d::unique_ptr<d::LogicalOperator> child, d::TableIndex index) {
    metadata(node);
    require(bool(child),"native Window requires its actual native child");
    child->ResolveOperatorTypes();
    const auto input=node.child()->output();
    require(child->types.size()==input.size(),"native Window child width differs");
    for (size_t i=0;i<input.size();++i)
        require(child->types[i].EqualsIncludingCollation(input[i]->data_type()),"native Window child type differs");
    const auto child_bindings=child->GetColumnBindings();
    const c::AttributeSeq attributes(input);
    auto window=d::make_uniq<d::LogicalWindow>(index);
    for (const auto &named : node.window_expressions()) {
        const auto alias=std::dynamic_pointer_cast<const c::Alias>(named);
        const auto expression=std::dynamic_pointer_cast<const c::WindowExpression>(alias->child());
        d::unique_ptr<d::Expression> bound=compile_native_ranking_window_expression(connection,*expression,attributes);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(bound,[&](auto &reference, auto &value) {
            require(reference.Index()<child_bindings.size(),"native Window input slot is outside its actual child");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),child_bindings[reference.Index()]);
        });
        window->expressions.push_back(std::move(bound));
    }
    window->children.push_back(std::move(child));
    window->ResolveOperatorTypes();
    // DuckDB's partitioned Window has NO_ORDER; global FIXED_ORDER is not an
    // independent proof of every stronger trailing child-order key Spark
    // WindowExecBase promises. Restore the complete declared order natively.
    const auto bindings=window->GetColumnBindings();
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq(node.output()));
    d::vector<d::BoundOrderByNode> orders;
    for (const auto &key : node.output_ordering()) {
        auto order=compiler.compile_order(*compiler.bind_order(key));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(order.expression,[&](auto &reference, auto &value) {
            require(reference.Index()<bindings.size(),"native Window output ordering slot is outside its actual layout");
            value=d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(),bindings[reference.Index()]);
        });
        orders.push_back(std::move(order));
    }
    require(!orders.empty(),"native Window lost its declared output ordering");
    auto restored=d::make_uniq<d::LogicalOrder>(std::move(orders));
    restored->children.push_back(std::move(window));
    restored->ResolveOperatorTypes();
    return restored;
}
} // namespace cspark
