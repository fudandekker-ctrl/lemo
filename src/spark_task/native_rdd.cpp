#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/spark_task/scan.hpp"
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
std::shared_ptr<const e::datasources::v2::BatchScanExec> find_scan_boundary(const e::SparkPlan::Ptr &root) {
    require(bool(root), "native RDD requires a detached physical region");
    auto node = root;
    for (;;) {
        if (auto scan = std::dynamic_pointer_cast<const e::datasources::v2::BatchScanExec>(node)) return scan;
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
        e::SparkPlan::Ptr detached, std::shared_ptr<const NativeRDDTaskServices> services)
    : rdd::RDD<d::DataChunk>(std::move(context), std::move(dependencies)), region_(std::move(detached)),
      boundary_(find_scan_boundary(region_)), services_(std::move(services)) {
    require(bool(services_), "native RDD requires its real Task services");
}
NativeDataSourceRDD::NativeDataSourceRDD(std::shared_ptr<SparkContext> context, e::SparkPlan::Ptr detached,
        c::Batch::Partitions inputs, std::shared_ptr<const NativeRDDTaskServices> services)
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
        std::shared_ptr<const NativeRDDTaskServices> services)
    : NativeBatchRDD(parent ? parent->context() : nullptr, parent_dependency(parent), std::move(detached), std::move(services)),
      parent_(std::move(parent)) {
    require(region()->children().size() == 1 &&
        (bool(std::dynamic_pointer_cast<const e::ProjectExec>(region())) || bool(std::dynamic_pointer_cast<const e::FilterExec>(region()))),
        "native narrow RDD requires its Project/Filter region");
    require(this->services() == parent_->services(), "native narrow parent belongs to different Task services");
    require(scan_boundary()->scan() == parent_->scan_boundary()->scan() &&
        region()->children()[0]->fast_equals(*parent_->region()) &&
        same_attributes(region()->children()[0]->output(), parent_->region()->output()),
        "native narrow RDD parent does not match the planned physical input");
}
NativeBatchRDD::IteratorPtr NativeBatchRDD::compute(const rdd::Partition &partition, TaskContext &task) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    const auto &source = source_rdd();
    const auto partitions = source.partitions();
    require(partition.index() >= 0 && size_t(partition.index()) < partitions->size() &&
        partitions->at(size_t(partition.index())).get() == &partition, "native RDD compute received a foreign source partition");
    require(context->partition_id() == partition.index(), "native RDD partition differs from its TaskContext");
    const auto &selected = static_cast<const NativeSourceRDDPartition &>(partition);
    // Compile the entire closed physical region, never a chain of parent
    // iterators. No detached Scan calls input_partitions or re-runs split policy.
    auto compilation = services_->open_compile_session();
    require(bool(compilation), "native RDD compile session unavailable");
    auto &connection = compilation->connection();
    auto binder = d::Binder::CreateBinder(*connection.context);
    NativeTaskSource input{1, source.input()->table_name(), source.input()->definition().schema};
    NativeTaskRegionOptions options; options.allocate_index = [&] { return binder->GenerateTableIndex(); };
    NativeLogicalPlan plan;
    plan.root = compile_native_task_region(connection, region_, {{boundary_,
        [&](d::Connection &target, const NativeTaskIndexAllocator &) {
            return compile_native_scan_input(target, *boundary_, input, *binder, source.output_to_source_column());
        }}}, options);
    plan.root->ResolveOperatorTypes(); plan.types = plan.root->types;
    Schema output;
    for (const auto &attribute : region_->output()) {
        const auto name = "__native_rdd_slot_" + std::to_string(output.size() + 1);
        plan.names.emplace_back(name);
        output.push_back({uint32_t(output.size() + 1), name, encode_duckdb_storage_type(attribute->data_type()), attribute->nullable()});
    }
    auto checked = finalize_native_task_fragment(serialize_native_fragment(connection, plan), {input}, std::move(output));
    auto unique_executor = services_->create_executor(*context);
    require(bool(unique_executor), "native RDD Task executor unavailable");
    auto executor = std::shared_ptr<DuckDBExecutor>(std::move(unique_executor));
    const auto uris = native_fixed_uri_input(*selected.input(), input.port);
    auto lease = services_->open_input_lease(uris.selected_uris(), executor);
    require(bool(lease), "native RDD input lease unavailable");
    auto files = uris.resolve_locations([&](const std::string &uri) { return lease->resolve_selected_uri(uri); });
    DuckDBPlan native{[checked, files](d::Connection &worker) {
        return restore_native_task(worker, checked->fragment(), {files}, {}, checked);
    }};
    auto lifetime = std::make_shared<InputLifetime>();
    lifetime->services = services_; lifetime->input = source.input(); lifetime->lease = std::move(lease);
    // Register before NativeTaskIterator's State listener. TaskContext's LIFO
    // order closes State first, including an interruption after resource creation
    // that throws from NativeTaskIterator::open before it returns an iterator.
    context->add_task_completion_listener([lifetime](TaskContext &) {});
    auto inner = task_backend::NativeTaskIterator::open(std::move(executor), native, std::move(context));
    return std::make_shared<LeasedNativeTaskIterator>(std::move(lifetime), std::move(inner));
}
NativeSparkPlanRDDBackend::NativeSparkPlanRDDBackend(std::shared_ptr<const NativeRDDTaskServices> services)
    : services_(std::move(services)), context_(services_ ? services_->spark_context() : nullptr) {
    require(bool(services_) && bool(context_), "native RDD backend requires real Task services and SparkContext");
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
    require(bool(node) && bool(native) && native->services() == services_ && native->context() == context_,
        "native narrow backend requires its real same-query parent RDD");
    return std::shared_ptr<NativeNarrowRDD>(new NativeNarrowRDD(std::move(native), node->clone(), services_));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::project(std::shared_ptr<const e::ProjectExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
NativeSparkPlanRDDBackend::BatchRDDPtr NativeSparkPlanRDDBackend::filter(std::shared_ptr<const e::FilterExec> node, BatchRDDPtr parent) const {
    return narrow(std::move(node), std::move(parent));
}
} // namespace cspark
