#include "lemo/protocol/task_analysis.hpp"
#include "lemo/native_planning/metrics.hpp"
#include "lemo/spark_task/native_rdd_compute.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/native_planning/fixed_input.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/task_backend/native_iterator.hpp"
#include "lemo/native_planning/range.hpp"
#include <mutex>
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
struct RangeSampleLifetime {
    std::mutex mutex;
    std::shared_ptr<DuckDBExecutor> executor;
    std::unique_ptr<NativeRangeSampleState> sample;
    bool closed=false;
    explicit RangeSampleLifetime(std::shared_ptr<DuckDBExecutor> owner) : executor(std::move(owner)) {}
    void initialize(duckdb::ClientContext &context,const NativeRangeSampleSpec &spec,uint32_t partition) {
        std::lock_guard<std::mutex> guard(mutex);
        require(!closed && !sample,"Range sample computation initialized after close or twice");
        sample=std::make_unique<NativeRangeSampleState>(context,spec,partition);
    }
    void append(duckdb::DataChunk &keys) {
        std::lock_guard<std::mutex> guard(mutex);require(sample && !closed,"Range sample iterator is closed");sample->append(keys);
    }
    struct BatchOwner {
        std::shared_ptr<DuckDBExecutor> executor;
        duckdb::unique_ptr<duckdb::DataChunk> batch;
    };
    std::shared_ptr<duckdb::DataChunk> take(duckdb::DataChunk *keys=nullptr) {
        std::lock_guard<std::mutex> guard(mutex);require(sample && !closed,"Range sample iterator is closed");
        auto batch=keys?sample->decorate(*keys):sample->next();
        if(!batch)return {};
        auto owner=std::make_shared<BatchOwner>(BatchOwner{executor,std::move(batch)});
        return std::shared_ptr<duckdb::DataChunk>(owner,owner->batch.get());
    }
    void close() {
        std::lock_guard<std::mutex> guard(mutex);closed=true;sample.reset();executor.reset();
    }
};
class RangeSampleIterator final : public Iterator<duckdb::DataChunk> {
public:
    RangeSampleIterator(std::shared_ptr<Iterator<duckdb::DataChunk>> input,std::shared_ptr<RangeSampleLifetime> lifetime,
            std::weak_ptr<TaskContext> context,bool resample)
        : input_(std::move(input)),lifetime_(std::move(lifetime)),context_(std::move(context)),resample_(resample) {}
    bool has_next() override {
        auto context=context_.lock();require(bool(context),"Range sample TaskContext expired");context->kill_task_if_interrupted();
        if(exhausted_)return false;
        require(!context->is_completed(),"Range sample TaskContext is completed");
        if(prepared_)return true;
        if(resample_) {
            if(!input_->has_next()) {exhausted_=true;return false;}
            auto keys=input_->next();prepared_=lifetime_->take(keys.get());
        } else {
            if(!drained_) {
                while(input_->has_next()) {auto keys=input_->next();lifetime_->append(*keys);}
                drained_=true;
            }
            prepared_=lifetime_->take();
            if(!prepared_)exhausted_=true;
        }
        return bool(prepared_);
    }
    std::shared_ptr<duckdb::DataChunk> next() override {
        if(!has_next())throw std::out_of_range("no more Range sample batches");
        return std::exchange(prepared_,{});
    }
private:
    std::shared_ptr<Iterator<duckdb::DataChunk>> input_;
    std::shared_ptr<RangeSampleLifetime> lifetime_;
    std::weak_ptr<TaskContext> context_;
    bool resample_,drained_=false,exhausted_=false;
    std::shared_ptr<duckdb::DataChunk> prepared_;
};
}

NativeRDDSealedCompute::NativeRDDSealedCompute(std::shared_ptr<const TaskComputationBase> computation,
        Input input, uint32_t source_port, Schema schema, std::optional<uint32_t> recipe_partitions,
        uint32_t recipe_identity) noexcept
    : computation_(std::move(computation)), input_(input), source_port_(source_port), output_schema_(std::move(schema)),
      region_recipe_partitions_(recipe_partitions), region_recipe_identity_(recipe_identity) {}
std::shared_ptr<const NativeRDDSealedCompute> NativeRDDSealedCompute::prepare(
        std::shared_ptr<const TaskComputationBase> computation, Input input, uint32_t source_port, Schema schema,
        std::optional<uint32_t> region_recipe_partitions) {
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
    bool has_recipe = false;
    if (const auto &region = computation->region()) for (const auto &node : region->nodes)
        has_recipe |= bool(node.fragment.range_input) || bool(node.fragment.collection_partitions);
    require(has_recipe == bool(region_recipe_partitions),
        "native direct Region source recipe requires explicit partition-domain attestation");
    uint32_t recipe_identity = 0;
    if (region_recipe_partitions) {
        require(input == Input::None, "native direct Region source recipe cannot acquire fixed inputs");
        recipe_identity = qualify_native_region_recipe(*computation, *region_recipe_partitions, 0).computation_identity;
    }
    return std::shared_ptr<const NativeRDDSealedCompute>(
        new NativeRDDSealedCompute(std::move(computation), input, source_port, std::move(schema),
            region_recipe_partitions, recipe_identity));
}
std::shared_ptr<Iterator<duckdb::DataChunk>> NativeRDDSealedCompute::execute(TaskContext &task,
        std::shared_ptr<const NativeRDDTaskServices> services,
        std::optional<NativeFixedInputUris> selected, std::optional<uint32_t> collection_partition,
        std::optional<uint32_t> range_partition, std::optional<uint32_t> input_partition,
        std::optional<uint32_t> region_partition) const {
    std::shared_ptr<TaskContext> context;
    try { context = task.shared_from_this(); }
    catch (const std::bad_weak_ptr &) { throw std::invalid_argument("native RDD compute requires a shared TaskContext"); }
    context->kill_task_if_interrupted();
    require(!context->is_completed(), "native RDD cannot compute in a completed TaskContext");
    require(bool(region_partition) == bool(region_recipe_partitions_),
        "native direct Region has a missing or foreign source Partition");
    std::optional<NativeRegionRecipeSelection> recipe;
    if (region_partition) {
        require(*region_partition < *region_recipe_partitions_ && context->partition_id() >= 0 &&
            uint32_t(context->partition_id()) == *region_partition && !selected &&
            !collection_partition && !range_partition && !input_partition,
            "native direct Region source Partition differs from its actual TaskContext/domain");
        recipe = NativeRegionRecipeSelection{region_recipe_identity_, *region_partition, *region_recipe_partitions_};
    }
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
    std::optional<uint32_t> sample_partition;
    if (const auto &region = checked->region())
        for (const auto &node : region->nodes) if (is_native_sample(node.fragment)) {
            const auto spec = decode_native_sample(node.fragment).sample;
            require(context->partition_id() >= 0 && uint32_t(context->partition_id()) < spec.partitions,
                "Sample TaskContext has a foreign Partition");
            sample_partition = uint32_t(context->partition_id());
        }
    const auto sample=checked->range_sample();
    auto sample_lifetime=sample?std::make_shared<RangeSampleLifetime>(executor):std::shared_ptr<RangeSampleLifetime>{};
    DuckDBPlan native{[checked, files = std::move(files), collection_partition, range_partition, input_partition,recipe,sample_lifetime,sample,sample_partition](duckdb::Connection &worker) {
        auto root=restore_native_task(worker, checked->fragment(), files, {}, checked, collection_partition, range_partition, input_partition,recipe,sample_partition);
        install_native_metrics(worker, root, checked->metrics());
        if(sample)sample_lifetime->initialize(*worker.context,*sample,*input_partition);
        return root;
    }};
    // Register before the stream listener. Original LIFO completion closes the
    // stream before lease release, including interruption while opening it.
    context->add_task_completion_listener([lifetime](TaskContext &) {});
    native.preserve_input_order = native_fragment_requires_input_order(*checked);
    auto inner = task_backend::NativeTaskIterator::open(std::move(executor), native, context);
    auto result=std::make_shared<NativeIterator>(std::move(lifetime),std::move(inner));
    if(sample) {
        context->add_task_completion_listener([sample_lifetime](TaskContext &){sample_lifetime->close();});
        return std::make_shared<RangeSampleIterator>(std::move(result),std::move(sample_lifetime),context,sample->resample);
    }
    return result;
}
} // namespace lemo
