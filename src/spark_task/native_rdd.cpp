#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/spark_task/scan.hpp"
#include "cspark/spark_task/input.hpp"
#include "cspark/rdd/coalesced_partitioner.hpp"
#include "cspark/spark_task/region.hpp"
#include "cspark/native_planning/fixed_input.hpp"
#include "cspark/native_planning/fragment.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/task_backend/native_iterator.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/rdd/dependency.hpp"
#include <duckdb/main/client_context.hpp>
#include <limits>
#include <numeric>

namespace cspark {
namespace e = execution;
namespace c = catalyst;
namespace d = duckdb;
namespace {
void require(bool value, const char *message) { if (!value) throw std::invalid_argument(message); }
e::SparkPlan::Ptr find_input_boundary(const e::SparkPlan::Ptr &root) {
    require(bool(root), "native RDD requires a detached physical region");
    auto node = root;
    for (;;) {
        if (std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(node) ||
            std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(node)) return node;
        require(bool(std::dynamic_pointer_cast<const e::ProjectExec>(node)) || bool(std::dynamic_pointer_cast<const e::FilterExec>(node)),
            "native RDD supports only the prepared Scan/Project/Filter narrow region");
        require(node->children().size() == 1, "native narrow region requires exactly one parent");
        node = node->children()[0];
    }
}
rdd::RDDNode::Dependencies parent_dependency(const std::shared_ptr<NativeBatchRDD> &parent) {
    require(bool(parent), "native narrow RDD requires its real parent");
    return {std::make_shared<rdd::OneToOneDependency<d::DataChunk>>(parent)};
}
bool same_attributes(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (left[i]->expr_id() != right[i]->expr_id() || left[i]->nullable() != right[i]->nullable() ||
            !left[i]->data_type().EqualsIncludingCollation(right[i]->data_type())) return false;
    return true;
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
      boundary_(find_input_boundary(region_)), services_(std::move(services)) {
    require(bool(services_), "native RDD requires its real planning services");
}
std::shared_ptr<const e::datasources::v2::BatchScanExec> NativeBatchRDD::scan_boundary() const {
    auto scan = std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(boundary_);
    if (!scan) throw std::logic_error("Shuffle boundary has no Scan boundary");
    return scan;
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
NativeNarrowRDD::NativeNarrowRDD(std::shared_ptr<NativeBatchRDD> parent, e::SparkPlan::Ptr detached,
        std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(parent ? parent->context() : nullptr, parent_dependency(parent), std::move(detached), std::move(services)),
      parent_(std::move(parent)) {
    require(region()->children().size() == 1 &&
        (bool(std::dynamic_pointer_cast<const e::ProjectExec>(region())) || bool(std::dynamic_pointer_cast<const e::FilterExec>(region()))),
        "native narrow RDD requires its Project/Filter region");
    require(this->services() == parent_->services(), "native narrow parent belongs to different Task services");
    require(input_boundary()->fast_equals(*parent_->input_boundary()) &&
        same_attributes(input_boundary()->output(), parent_->input_boundary()->output()) &&
        region()->children()[0]->fast_equals(*parent_->region()) &&
        same_attributes(region()->children()[0]->output(), parent_->region()->output()),
        "native narrow RDD parent does not match the planned physical input");
}
NativeShuffledRDD::NativeShuffledRDD(std::shared_ptr<NativeBatchRDD> parent, e::SparkPlan::Ptr detached,
        std::shared_ptr<NativeBatchShuffleDependency> dependency, std::shared_ptr<const NativeRDDPlanningServices> services)
    : NativeBatchRDD(parent ? parent->context() : nullptr, {dependency}, std::move(detached), std::move(services)),
      parent_(std::move(parent)), dependency_(std::move(dependency)),
      handle_(dependency_ ? std::dynamic_pointer_cast<const NativeShuffleHandle>(dependency_->shuffle_handle()) : nullptr),
      input_schema_(native_rdd_task_output_schema(*parent_)),
      specs_{std::make_shared<e::CoalescedPartitionSpec>(0,1)},
      partitioner_(std::make_shared<rdd::CoalescedPartitioner>(dependency_->partitioner(), std::vector<int32_t>{0})) {
    require(bool(handle_), "native Gather requires its actual NativeShuffleHandle");
    handle_->validate(dependency_);
    require(dependency_->rdd() == parent_ && this->services() == parent_->services(), "native Gather parent identity differs");
    require(bool(std::dynamic_pointer_cast<const e::exchange::ShuffleExchangeExec>(region())) &&
        region()->children().size() == 1 && region()->children()[0]->fast_equals(*parent_->region()) &&
        same_attributes(region()->output(),parent_->region()->output()), "native Gather physical child differs");
    // Sealed positional input schema is exactly the producer Task output schema.
    (void)native_rdd_task_output_schema(*parent_, input_schema_);
    partitions_.push_back(std::make_shared<NativeShuffledRDDPartition>(0,specs_[0]));
}
const NativeDataSourceRDD &NativeShuffledRDD::source_rdd() const {
    throw std::logic_error("Shuffle boundary has no fixed source RDD");
}
std::vector<std::string> NativeShuffledRDD::get_preferred_locations(const rdd::Partition &) const {
    throw std::logic_error("native Shuffle preferred locations require actual MapOutputTracker");
}
Schema native_rdd_task_output_schema(const NativeBatchRDD &rdd, const std::optional<Schema> &storage_schema) {
    const auto attributes = rdd.region()->output();
    if (storage_schema) {
        validate_storage_schema(*storage_schema);
        require(storage_schema->size() == attributes.size(), "native RDD storage output width differs from physical output");
        for (size_t i = 0; i < attributes.size(); ++i)
            require((*storage_schema)[i].type == encode_duckdb_storage_type(attributes[i]->data_type()) &&
                (!attributes[i]->nullable() || (*storage_schema)[i].nullable),
                "native RDD storage output type/nullability differs from physical output");
        return *storage_schema;
    }
    Schema output;
    for (const auto &attribute : attributes) {
        const auto name = "__native_rdd_slot_" + std::to_string(output.size() + 1);
        output.push_back({uint32_t(output.size() + 1), name, encode_duckdb_storage_type(attribute->data_type()), attribute->nullable()});
    }
    return output;
}
NativeRDDCompiledRegion compile_native_rdd_region(const NativeBatchRDD &rdd, const std::optional<Schema> &storage_schema) {
    const auto &boundary = rdd.boundary_rdd();
    auto compilation = rdd.services()->open_compile_session();
    require(bool(compilation), "native RDD compile session unavailable");
    auto &connection = compilation->connection();
    auto binder = d::Binder::CreateBinder(*connection.context);
    NativeTaskSource input;
    input.port = 1;
    const auto *source = dynamic_cast<const NativeDataSourceRDD *>(&boundary);
    const auto *shuffle = dynamic_cast<const NativeShuffledRDD *>(&boundary);
    require(bool(source) != bool(shuffle), "native compilation requires its real Source or Shuffle boundary RDD");
    if (source) {
        input.identity = source->input()->table_name();
        input.schema = source->input()->definition().schema;
    } else {
        shuffle->handle()->validate(shuffle->dependency());
        input.identity = "__native_shuffle_input";
        input.schema = shuffle->input_schema();
    }
    NativeTaskRegionOptions options; options.allocate_index = [&] { return binder->GenerateTableIndex(); };
    NativeLogicalPlan plan;
    plan.root = compile_native_task_region(connection, rdd.region(), {{rdd.input_boundary(),
        [&](d::Connection &target, const NativeTaskIndexAllocator &) {
            if (source) return compile_native_scan_input(target, *source->scan_boundary(), input, *binder, source->output_to_source_column());
            return compile_native_boundary_input(target, rdd.input_boundary()->output(), input, *binder);
        }}}, options);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    auto output = native_rdd_task_output_schema(rdd, storage_schema);
    for (const auto &field : output) plan.names.emplace_back(field.name);
    auto checked = finalize_native_task_fragment(serialize_native_fragment(connection, plan), {input}, std::move(output));
    return {std::move(checked), input.port};
}
NativeBatchRDD::IteratorPtr NativeBatchRDD::compute(const rdd::Partition &partition, TaskContext &task) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    if (dynamic_cast<const NativeShuffledRDD *>(&boundary_rdd()))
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
NativeSparkPlanRDDBackend::NativeSparkPlanRDDBackend(std::shared_ptr<const NativeRDDPlanningServices> services)
    : services_(std::move(services)), context_(services_ ? services_->spark_context() : nullptr) {
    require(bool(services_) && bool(context_), "native RDD backend requires real planning services and SparkContext");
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
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::narrow(const e::SparkPlan::Ptr &node, BatchRDDPtr parent) const {
    auto native = std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(bool(node) && bool(native) &&
        (dynamic_cast<NativeDataSourceRDD *>(native.get()) || dynamic_cast<NativeNarrowRDD *>(native.get()) ||
         dynamic_cast<NativeShuffledRDD *>(native.get())) && native->services() == services_ && native->context() == context_,
        "native narrow backend requires its real same-query parent RDD");
    return std::shared_ptr<NativeNarrowRDD>(new NativeNarrowRDD(std::move(native), node->clone(), services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::project(std::shared_ptr<const e::ProjectExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::filter(std::shared_ptr<const e::FilterExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::shuffle_exchange(
        std::shared_ptr<const e::exchange::ShuffleExchangeExec> node, BatchRDDPtr parent) const {
    auto native = std::dynamic_pointer_cast<NativeBatchRDD>(parent);
    require(bool(node) && bool(native) &&
        (dynamic_cast<NativeDataSourceRDD *>(native.get()) || dynamic_cast<NativeNarrowRDD *>(native.get()) ||
         dynamic_cast<NativeShuffledRDD *>(native.get())) && native->services() == services_ && native->context() == context_,
        "native Gather requires its actual same-query parent RDD");
    require(bool(std::dynamic_pointer_cast<const c::SinglePartition>(node->output_partitioning())),
        "native Shuffle currently requires SinglePartition; other Shuffle families are not installed");
    require(node->child()->fast_equals(*native->region()) && same_attributes(node->output(),native->region()->output()),
        "native Gather parent does not match physical input");
    (void)native_rdd_task_output_schema(*native); // qualify the producer storage layout before registration
    NativeBatchShuffleDependency::Options roles;
    roles.serializer = std::shared_ptr<serializer::Serializer>{};
    roles.shuffle_writer_processor = std::shared_ptr<shuffle::ShuffleWriteProcessor>{};
    // Explicit absent native IO roles are declarations, not fake serializers.
    auto dependency = NativeBatchShuffleDependency::create(native, std::make_shared<rdd::ConstantPartitioner>(), roles);
    return std::shared_ptr<NativeShuffledRDD>(new NativeShuffledRDD(native,node->clone(),std::move(dependency),services_));
}
} // namespace cspark
