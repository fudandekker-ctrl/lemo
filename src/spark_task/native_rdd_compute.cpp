#include "lemo/spark_task/native_rdd_compute.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/task_backend/native_iterator.hpp"
#include "lemo/executor/executor.hpp"
#include <stdexcept>

namespace lemo {
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
// Native stream closure precedes input-lease release, just as in the original
// NativeBatchRDD body. Neither this value nor its listener owns TaskContext.
struct InputLifetime {
    std::shared_ptr<const NativeRDDTaskServices> services;
    std::optional<NativeFixedInputUris> selected;
    std::unique_ptr<NativeRDDInputLease> lease;
};
class NativeIterator final : public Iterator<duckdb::DataChunk> {
public:
    NativeIterator(std::shared_ptr<InputLifetime> lifetime,
            std::shared_ptr<task_backend::NativeTaskIterator> inner)
        : lifetime_(std::move(lifetime)), inner_(std::move(inner)) {}
    bool has_next() override { return inner_->has_next(); }
    std::shared_ptr<duckdb::DataChunk> next() override { return inner_->next(); }
private:
    const std::shared_ptr<InputLifetime> lifetime_;
    const std::shared_ptr<task_backend::NativeTaskIterator> inner_;
};
}

NativeRDDSealedCompute::NativeRDDSealedCompute(std::shared_ptr<const TaskComputationBase> computation,
        Input input, uint32_t source_port, Schema schema) noexcept
    : computation_(std::move(computation)), input_(input), source_port_(source_port), output_schema_(std::move(schema)) {}
std::shared_ptr<const NativeRDDSealedCompute> NativeRDDSealedCompute::prepare(
        std::shared_ptr<const TaskComputationBase> computation, Input input, uint32_t source_port, Schema schema) {
    require(bool(computation), "native RDD direct compute requires its sealed computation");
    require(input == Input::None || input == Input::FixedSource, "invalid native RDD direct input role");
    const auto &sources = computation->fragment().sources;
    if (input == Input::None) {
        require(sources.empty() && source_port == 0, "native inputless leaf computation fabricated external inputs");
    } else {
        require(sources.size() == 1 && sources.front().port == source_port,
            "native RDD direct computation differs from its actual single fixed source");
    }
    validate_storage_schema(schema);
    require(computation->fragment().output_schema == schema,
        "native RDD direct output layout differs from its checked computation");
    return std::shared_ptr<const NativeRDDSealedCompute>(
        new NativeRDDSealedCompute(std::move(computation), input, source_port, std::move(schema)));
}
std::shared_ptr<Iterator<duckdb::DataChunk>> NativeRDDSealedCompute::execute(TaskContext &task,
        std::shared_ptr<const NativeRDDTaskServices> services,
        std::optional<NativeFixedInputUris> selected, std::optional<uint32_t> collection_partition,
        std::optional<uint32_t> range_partition) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    require(bool(services), "native RDD compute requires actual task-local execution services");
    require((input_ == Input::None && !selected) || (input_ == Input::FixedSource && bool(selected)),
        "native RDD direct computation has a foreign input role");
    require(!selected || selected->native_port() == source_port_,
        "native RDD direct input differs from its owner-sealed source port");
    auto unique_executor = services->create_executor(*context);
    require(bool(unique_executor), input_ == Input::None ?
        "native inputless leaf Task executor unavailable" : "native RDD Task executor unavailable");
    auto executor = std::shared_ptr<DuckDBExecutor>(std::move(unique_executor));
    auto lifetime = std::make_shared<InputLifetime>();
    lifetime->services = std::move(services);
    if (selected) lifetime->selected.emplace(std::move(*selected));
    std::vector<NativeFileInput> files;
    if (input_ == Input::FixedSource) {
        const auto &uris = *lifetime->selected;
        lifetime->lease = lifetime->services->open_input_lease(uris.selected_uris(), executor);
        require(bool(lifetime->lease), "native RDD input lease unavailable");
        files.push_back(uris.resolve_locations([&](const std::string &uri) {
            return lifetime->lease->resolve_selected_uri(uri);
        }));
    }
    auto checked = computation_;
    DuckDBPlan native{[checked, files = std::move(files), collection_partition, range_partition](duckdb::Connection &worker) {
        return restore_native_task(worker, checked->fragment(), files, {}, checked, collection_partition, range_partition);
    }};
    // Register before the stream listener. Original LIFO completion closes the
    // stream before lease release, including interruption while opening it.
    context->add_task_completion_listener([lifetime](TaskContext &) {});
    auto inner = task_backend::NativeTaskIterator::open(std::move(executor), native, std::move(context));
    return std::make_shared<NativeIterator>(std::move(lifetime), std::move(inner));
}
} // namespace lemo
