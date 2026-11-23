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
    require(node.partition_spec().empty() && !node.window_expressions().empty() && !node.order_spec().empty(),
        "native Window first profile requires global ordered ranking");
    require(node.child() && !node.child()->output().empty() &&
        dynamic_cast<const c::SinglePartition *>(node.child()->output_partitioning().get()) &&
        e::exchange::ValidateRequirements::validate_node(node),
        "native Window requires its actual complete Single input and ordering");
    const auto input=node.child()->output();
    std::vector<c::ExprId> ids;
    for (const auto &attribute : input) {
        require(attribute && std::find(ids.begin(),ids.end(),attribute->expr_id())==ids.end(),
            "native Window first profile requires distinct actual input identities");
        ids.push_back(attribute->expr_id());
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
        require(expression->window_spec()->partition_spec().empty() &&
            expression->window_spec()->order_spec().size()==node.order_spec().size(),
            "native Window expression specification differs from its actual operator");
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
void parent_scope(const e::window::WindowExec &node, const NativeBatchRDD &parent) {
    metadata(node);
    require(node.child()->fast_equals(*parent.region()) && same_attributes(node.child()->output(),parent.region()->output()) &&
        parent.get_num_partitions()==1 && parent.partitions()->size()==1 && parent.partitions()->front()->index()==0,
        "native Window differs from its actual complete parent domain");
    const auto sorted=dynamic_cast<const NativeNarrowRDD *>(&parent);
    const auto sort=std::dynamic_pointer_cast<const e::SortExec>(parent.region());
    require(sorted && sort && sorted->sort_binding() && !sorted->limit_binding(),
        "native Window first profile requires its actual qualified Sort parent");
    sorted->sort_binding()->validate(*sort,sorted->parent()->region()->output(),native_rdd_task_output_schema(*sorted->parent()));
    const auto shuffle=std::dynamic_pointer_cast<NativeShuffledRDD>(sorted->parent());
    const auto exchange=shuffle?std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(shuffle->region()):nullptr;
    require(shuffle && exchange && dynamic_cast<const c::SinglePartition *>(exchange->output_partitioning().get()) &&
        shuffle->get_num_partitions()==1 && shuffle->handle()->num_partitions()==1 && !shuffle->hash_binding() &&
        !shuffle->collect_origin() && !shuffle->take_ordered_origin() &&
        parent.context()==shuffle->context() && parent.services()==shuffle->services(),
        "native Window first profile requires the original Single Shuffle");
    shuffle->handle()->validate(shuffle->dependency());
    std::shared_ptr<const NativeBatchRDD> source=shuffle->parent();
    while (const auto narrow=std::dynamic_pointer_cast<const NativeNarrowRDD>(source)) {
        const auto pp=narrow->region();
        require((dynamic_cast<const e::ProjectExec *>(pp.get()) || dynamic_cast<const e::FilterExec *>(pp.get())) &&
            !narrow->sort_binding() && !narrow->limit_binding(),
            "native Window first input requires fixed-source Project/Filter");
        for (const auto &expression : pp->expressions())
            require(expression && expression->deterministic(),"native Window input requires deterministic Project/Filter");
        require(narrow->context()==parent.context() && narrow->services()==parent.services(),
            "native Window input mixes query context/services");
        source=narrow->parent();
    }
    require(dynamic_cast<const NativeDataSourceRDD *>(source.get()) && source->get_num_partitions()>0 &&
        source->context()==parent.context() && source->services()==parent.services(),
        "native Window first input requires its actual positive fixed-source domain");
}
}
NativeWindowBinding::NativeWindowBinding(d::Connection &connection, const e::window::WindowExec &node,
        std::shared_ptr<const NativeBatchRDD> parent)
    : actual_(std::dynamic_pointer_cast<const e::window::WindowExec>(node.clone())),
      input_layout_(std::make_shared<const NativeRDDOutputLayout>(native_rdd_output_layout(*parent))) {
    validate(node,*parent);
    revalidate(connection,node);
}
void NativeWindowBinding::validate(const e::window::WindowExec &node, const NativeBatchRDD &parent) const {
    require(actual_ && input_layout_->owner().get()==&parent && node.fast_equals(*actual_),
        "native Window immutable actual plan/parent differs");
    parent_scope(node,parent);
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
    require(dependency && dependency->rdd()==parent_ && dependency->get_parents(0)==std::vector<int32_t>{0} &&
        *partitions()==*parent_->partitions(),"native Window lost its complete actual OneToOne domain");
}
std::vector<NativeRDDTaskInput> NativeWindowRDD::task_inputs() const {
    validate();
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
d::unique_ptr<d::LogicalOperator> compile_native_global_window(d::Connection &connection,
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
    // DuckDB's global Window has FIXED_ORDER for its own keys, not an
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
