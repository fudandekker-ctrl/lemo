#include <duckdb/main/relation.hpp>
#include <duckdb/main/relation/table_function_relation.hpp>
#include "lemo/spark_task/tail.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/native_planning/fragment_compilation.hpp"
#include <duckdb/planner/binder.hpp>
#include <duckdb/main/client_context.hpp>
namespace lemo {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
namespace {
void require(bool condition, const char *message) { if (!condition) throw std::invalid_argument(message); }
void validate_tail_parent(const e::CollectTailExec &node, NativeCollectTailScope scope,
        const NativeBatchPlanningRDD &parent) {
    require(node.limit() > 0, "Tail zero bound must use its empty branch");
    if (scope == NativeCollectTailScope::Candidate) {
        require(parent.get_num_partitions() > 1 && node.child()->fast_equals(*parent.region()),
            "Tail Candidate requires its actual child");
        return;
    }
    require(scope == NativeCollectTailScope::Final && parent.get_num_partitions() == 1,
        "Tail Final requires one actual partition");
    auto access = e::CurrentAccess::get();
    const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(parent.self());
    if (shuffle && shuffle->tail_origin()) {
        const auto candidate = access.cast<const NativeCollectTailPlanningRDD>(shuffle->parent());
        require(shuffle->tail_origin()->fast_equals(node) && shuffle->region()->fast_equals(node) && candidate &&
            candidate->phase_binding()->scope() == NativeCollectTailScope::Candidate,
            "Tail Final requires its actual Candidate Gather");
        candidate->phase_binding()->validate(node, *candidate->parent());
    } else {
        // A prepared Single Exchange or a one-bucket Hash Exchange is an
        // ordinary actual child, not another collector's unfinished Gather.
        require(!shuffle || (!shuffle->collect_origin() && !shuffle->take_ordered_origin()),
            "Tail ordinary actual child cannot be an internal Gather");
        require(node.child()->fast_equals(*parent.region()), "Tail single input is not its actual child");
    }
}
}
NativeCollectTailBinding::GCArgs NativeCollectTailBinding::prepare(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const e::CollectTailExec> node, NativeCollectTailScope scope,
        e::PlanningBorrow<const NativeBatchPlanningRDD> parent) {
    require(node && parent, "Tail requires its actual parent");
    auto actual = access.cast<const e::CollectTailExec>(clone_native_region(node));
    auto layout = prepare_native_rdd_output_layout(parent);
    // Validation is shared with every later consumer; the immutable input owner
    // prevents a candidate/final certificate from being attached to another RDD.
    auto args = GCArgs{Fields(std::make_tuple(access.member(actual), scope, access.member(parent), access.member(layout)))};
    validate_tail_parent(*node, scope, *parent);
    layout->validate(*parent, prepare_native_rdd_output_schema(*parent));
    return args;
}
e::PlanningBorrow<const e::CollectTailExec> NativeCollectTailBinding::actual() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
NativeBatchPlanningRDD::Ptr NativeCollectTailBinding::parent() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
NativeRDDOutputLayout::Ptr NativeCollectTailBinding::input_layout() const { return e::CurrentAccess::get().local(fields_.get<3>()); }
void NativeCollectTailBinding::validate(const e::CollectTailExec &node, const NativeBatchPlanningRDD &input) const {
    require(actual()->fast_equals(node) && (parent() ? &*parent() : nullptr) == &input && node.limit() > 0,
        "Tail immutable owner or bounds changed");
    input_layout()->validate(input, prepare_native_rdd_output_schema(input));
    validate_tail_parent(node, scope(), input);
}
NativeBatchPlanningRDD::Ptr NativeCollectTailPlanningRDD::parent() const {
    require(inputs().size() == 1, "Tail lost its one-to-one parent");
    return e::CurrentAccess::get().cast<const NativeBatchPlanningRDD>(inputs()[0]);
}
std::shared_ptr<NativeCollectTailRDD> NativeCollectTailPlanningRDD::typed_core() const { return std::static_pointer_cast<NativeCollectTailRDD>(native_core()); }
NativeCollectTailBinding::Ptr NativeCollectTailPlanningRDD::phase_binding() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
NativeCollectTailPlanningRDD::GCArgs NativeCollectTailPlanningRDD::prepare(e::PlanningOwnerAccess &access,
        e::SparkPlan::Ptr node, Ptr parent, NativePlanningServicesAttachment services, NativeCollectTailBinding::Ptr binding) {
    require(node && parent && binding && services.get() == parent->services() && services.context() == parent->context(), "Tail phase requires its same-query parent");
    auto region = clone_native_region(node); auto actual = access.cast<const e::CollectTailExec>(region);
    require(bool(actual), "Tail phase has another physical owner"); binding->validate(*actual, *parent);
    auto core = std::shared_ptr<NativeCollectTailRDD>(new NativeCollectTailRDD(parent->native_core(), services.get()));
    return {prepare_base(access, region, {parent}, NativeRDDCoreAttachment(std::move(core))), {access.member(binding)}};
}
NativeBatchPlanningRDD::Ptr NativeCollectTailPlanningRDD::boundary_rdd() const { return self(); }
e::PlanningBorrow<const NativeDataSourcePlanningRDD> NativeCollectTailPlanningRDD::source_rdd() const { throw std::logic_error("Tail consumes computed output"); }
std::vector<NativeRDDTaskInput> NativeCollectTailPlanningRDD::task_inputs() const { return {{region()->children()[0], parent()}}; }
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::collect_tail(e::PlanningBorrow<const e::CollectTailExec> node, BatchRDDPtr input) const {
    auto access = e::CurrentAccess::get(); auto parent = access.cast<const NativeBatchPlanningRDD>(input);
    require(node && parent && parent->services() == services() && parent->context() == context() &&
        node->child()->fast_equals(*parent->region()), "Tail requires its actual same-query child");
    if (node->limit() == 0 || parent->get_num_partitions() == 0)
        return c::NodeFactory<NativeEmptyPlanningRDD>::make(access, node, services_attachment(), parent);
    const auto phase = [&](NativeCollectTailScope scope, NativeBatchPlanningRDD::Ptr actual) -> NativeBatchPlanningRDD::Ptr {
        auto binding = c::NodeFactory<NativeCollectTailBinding>::make(access, node, scope, actual);
        return c::NodeFactory<NativeCollectTailPlanningRDD>::make(access, node, actual, services_attachment(), binding);
    };
    if (parent->get_num_partitions() == 1) return phase(NativeCollectTailScope::Final, parent);
    parent = phase(NativeCollectTailScope::Candidate, parent);
    NativeBatchShuffleDependency::Options roles; roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    auto dependency = NativeBatchShuffleDependency::create(parent->native_core(), std::make_shared<rdd::ConstantPartitioner>(), roles);
    auto origin = access.cast<const e::CollectTailExec>(clone_native_region(node));
    auto shuffled = c::NodeFactory<NativeShuffledPlanningRDD>::make(access, node, parent, std::move(dependency), services_attachment(), NativeHashShuffleBinding::Ptr{}, origin);
    return phase(NativeCollectTailScope::Final, shuffled);
}
NativeRDDCompiledRegion compile_native_tail_phase(const NativeCollectTailPlanningRDD &rdd,
        const NativeRDDRegionSelection &selection, const std::optional<Schema> &storage) {
    auto actual = e::CurrentAccess::get().cast<const e::CollectTailExec>(rdd.region());
    require(actual && selection.inputs.size() == 1 && selection.inputs[0].owner == rdd.parent() &&
        selection.inputs[0].boundary == rdd.region()->children()[0], "Tail requires its exact computed cutoff");
    rdd.phase_binding()->validate(*actual, *rdd.parent());
    const auto prepared_input = prepare_native_rdd_input_layout(selection.inputs[0]);
    const auto &schema = prepared_input->storage_schema();
    auto layout = prepare_native_rdd_output_layout(rdd.self(), storage);
    require(schema == layout->storage_schema(), "Tail must retain the entire storage row domain");
    auto session = rdd.planning_services()->open_compile_session(); require(bool(session), "Tail compile session unavailable");
    auto &connection = session->connection(); auto binder = d::Binder::CreateBinder(*connection.context);
    NativeTaskSource source{1, "__native_tail_computed_input", schema};
    // The storage identity includes the private row carrier when the public
    // business width is zero. Tail does not interpret any payload value.
    auto proxy = rdd.parent()->region()->output();
    NativeLogicalPlan plan;
    if (proxy.empty()) {
        // Compile a storage-level proxy through the authenticated layout. The
        // semantic row carrier remains private to this computation boundary.
        auto input = native_source_definition(source); register_native_fragment_source(connection, input);
        auto query = connection.TableFunction(native_source_function(source.port))->GetQueryNode();
        connection.context->RunFunctionInTransaction([&] { auto bound = binder->Bind(*query); plan.root = std::move(bound.plan); plan.types = std::move(bound.types); });
    } else plan.root = compile_native_boundary_input(connection, proxy, source, *binder, NativeInputProjection::identity());
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    for (const auto &field : schema) plan.names.emplace_back(field.name);
    auto identity = native_task_fragment(serialize_native_fragment(connection, plan), {source}, schema);
    auto fragment = make_native_tail(identity, uint64_t(actual->limit()), rdd.phase_binding()->scope() == NativeCollectTailScope::Final);
    return {make_task_computation_base(fragment), 1, {{0, 1}}, std::move(layout)};
}
} // namespace lemo
