#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_job_compilation.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/spark_task/metrics.hpp"
#include <duckdb/main/connection.hpp>
#include <algorithm>
#include <stdexcept>

namespace lemo {
namespace {
void require_fragment(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(message);
}

const PlanStage &fragment_stage(const ExecutionPlan &plan, uint32_t id) {
    const auto it = std::find_if(plan.stages.begin(), plan.stages.end(),
        [id](const auto &stage) { return stage.id == id; });
    require_fragment(it != plan.stages.end(), "fragment Job lost a stage");
    return *it;
}

// Plan validation already proves split coverage, routing and input schemas.
// Restrict the attachment to a fixed scan and at most one complete group exchange.
const PlanStage *validate_read_shape(const NativeQuery &query, const ExecutionPlan &plan, uint32_t buckets) {
    const auto &relation = query.relational->relations.front();
    const auto &block = query.native_blocks.front();
    const auto &result = fragment_stage(plan, plan.result_stage);
    const auto matches = [&](const PlanStage &stage, NativePartitionScope scope) {
        return !stage.table_output && !stage.tasks.empty() && stage.native_fragment && stage.native_variants.empty() &&
            stage.native_fragment->sources.size() == 1 && stage.native_fragment->sources.front().identity == relation.table &&
            stage.native_fragment->sources.front().port == relation.id && stage.native_fragment->partitioning.scope == scope;
    };
    require_fragment(plan.snapshots.size() == 1 && result.exchanges.empty() &&
        matches(result, block.aggregation ? NativePartitionScope::HashAggregate : NativePartitionScope::RowLocal) &&
        result.tasks.size() == plan.partition_count &&
        stage_output_schema(result, plan.result_port) == scalar_storage_schema(block.output_schema),
        "fragment Job changed the fixed result contract");
    const PlanStage *writer = nullptr;
    if (plan.stages.size() == 2) {
        const auto &input = result.tasks.front().inputs.at(0);
        require_fragment(block.aggregation && input.producer && result.tasks.size() == buckets,
            "fragment Job requires a grouped Shuffle reader");
        writer = &fragment_stage(plan, input.producer->stage_id);
        require_fragment(matches(*writer, NativePartitionScope::RowLocal) && writer->tasks.size() > 1 &&
            writer->native_fragment->metrics.empty() && writer->exchanges.size() == 1,
            "fragment Job requires one scan writer");
        const auto &edge = writer->exchanges.front();
        const auto &keys = result.native_fragment->partitioning.keys;
        require_fragment(edge.kind == ExchangeKind::Hash && edge.buckets == buckets && keys.size() == 1 &&
            keys.front().port == relation.id && edge.key_fields.size() == 1 && edge.key_fields.front() == keys.front().field,
            "fragment Job changed the grouping key");
    } else {
        require_fragment(plan.stages.size() == 1 && (!block.aggregation || result.tasks.size() == 1),
            "fragment Job requires a complete input or one Hash exchange");
    }
    for (const auto &task : (writer ? writer->tasks : result.tasks)) {
        require_fragment(task.input_ports.size() == 1 && task.input_ports.front().kind == PartitionReadKind::Source &&
            task.input_ports.front().port == relation.id && task.input_ports.front().inputs.size() == task.inputs.size(),
            "fragment Job changed the source port");
    }
    for (const auto &task : result.tasks) {
        require_fragment(task.output_ports.size() == 1 && task.output_ports.front().port == plan.result_port &&
            task.output_ports.front().layout == OutputLayout::Single, "fragment Job requires one output per task");
        if (!writer) continue;
        const auto &edge = writer->exchanges.front();
        const auto &input = task.inputs.at(0);
        require_fragment(task.inputs.size() == 1 && task.input_ports.size() == 1 &&
            task.input_ports.front().kind == PartitionReadKind::Shuffle && task.input_ports.front().exchange == edge.id &&
            input.producer && input.producer->stage_id == writer->id && input.producer->port == edge.port &&
            input.shuffle && !input.shuffle->map_begin && input.shuffle->map_end == writer->tasks.size() &&
            input.shuffle->bucket_end == input.producer->partition + 1,
            "fragment Job requires one complete bucket per result task");
    }
    return writer;
}

// The Coordinator publishes before returning. This terminal observation has
// no authority over scheduling, file ownership or the set of winning attempts.
struct Completion {
    std::optional<NativeResultActionPublication> publication;
    std::exception_ptr error;
    bool finished = false;
};
class FragmentObserver final : public NativeResultActionObserver {
public:
    explicit FragmentObserver(std::shared_ptr<Completion> state) : state_(std::move(state)) {}
    void finished(std::optional<NativeResultActionPublication> receipt, std::exception_ptr error) override {
        if (state_->finished) throw std::logic_error("duplicate fragment action completion");
        state_->finished = true;
        state_->publication = std::move(receipt);
        state_->error = error;
    }
private:
    std::shared_ptr<Completion> state_;
};

class FragmentAction final : public ResultAction {
public:
    explicit FragmentAction(std::shared_ptr<const NativeJobCompilation> job) : job_(std::move(job)) {}
    DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition,
            QueryResultDelivery delivery) override {
        const bool remote = delivery == QueryResultDelivery::RemotePartitions;
        require_fragment(remote || delivery == QueryResultDelivery::LocalFile, "unknown fragment result delivery");
        require_fragment(job_ && job_->fragment && definition.native_job == job_ && !definition.native_job.owner_before(job_) &&
            !job_.owner_before(definition.native_job) && definition.plan &&
            definition.plan->query() == coordinator.query_id() &&
            execution_plan_matches_validation(definition.plan->plan(), job_->definition),
            "fragment action received a foreign compilation");
        // A read-only materialization observer may follow recovery, but
        // this binding cannot authorize a different graph or read policy.
        const auto &adaptive = definition.adaptive;
        require_fragment(!definition.result_action_factory && !definition.preparation &&
            !definition.adaptive_controller && definition.cache_generations.empty() && !job_->make_result_observer &&
            (!adaptive || (adaptive->materialization_observer && adaptive->regions.empty() && !adaptive->encode &&
                !adaptive->select_equi_join && !adaptive->shuffle_read_policy)),
            "unexpected fragment execution attachment");

        const auto snapshot = definition.plan;
        auto completion = std::make_shared<Completion>();
        auto execution = std::make_shared<NativeJobCompilation>(*job_);
        job_.reset();
        execution->make_result_observer = [completion, snapshot](auto actual) {
            require_fragment(actual == snapshot, "fragment action snapshot changed");
            return std::make_unique<FragmentObserver>(completion);
        };
        definition.native_job = std::move(execution);
        auto delivered = coordinator.execute_result(std::move(definition), delivery);
        if (completion->error) std::rethrow_exception(completion->error);
        const auto &receipt = completion->publication;
        if (!completion->finished || !receipt || receipt->definition != snapshot || !receipt->stage_round ||
            receipt->remote != remote || delivered.sealed_empty || receipt->publication.bytes != delivered.bytes ||
            receipt->publication.sha256 != delivered.sha256)
            throw std::logic_error("fragment action did not observe its published result");
        if (remote) {
            // Coordinator omits empty outputs unless every task was empty.
            // The protected QueryService handoff checks exact winning attempts,
            // owners and digests. Check membership and order in the result DAG.
            if (!delivered.artifact.empty() || delivered.remote_files.empty())
                throw std::logic_error("expected remote fragment outputs");
            const auto &stage = fragment_stage(snapshot->plan(), snapshot->plan().result_stage);
            auto task = stage.tasks.begin();
            for (const auto &file : delivered.remote_files) {
                while (task != stage.tasks.end() && task->id != file.identity.task_id) ++task;
                if (task == stage.tasks.end() || file.identity.query_id != snapshot->query() ||
                    file.identity.stage_id != stage.id || file.output != 0)
                    throw std::logic_error("remote fragment output does not match its task");
                ++task;
            }
        } else if (delivered.artifact.empty() || !delivered.remote_files.empty()) {
            throw std::logic_error("expected a local fragment output");
        }
        return delivered;
    }
private:
    std::shared_ptr<const NativeJobCompilation> job_;
};

class FragmentActionFactory final : public ResultActionFactory {
public:
    explicit FragmentActionFactory(std::shared_ptr<const NativeJobCompilation> job) : job_(std::move(job)) {}
    std::unique_ptr<ResultAction> create() const override {
        return std::make_unique<FragmentAction>(job_);
    }
private:
    const std::shared_ptr<const NativeJobCompilation> job_;
};
} // namespace

CompiledQuery NativeReadPlanningApplication::compile_fragment_job(const NativeQuery &query, const TableCatalog &fixed,
        uint32_t partitions, const PlanningCheck &check, bool count_output_rows,
        const NativePlanningOptions &options) const {
    check();
    require_fragment(can_compile_fragment_job(query, fixed, partitions, options, {}),
        "fragment Job requires an eligible pinned projection or grouping");
    auto job = compile_eligible_fragment(query, fixed, partitions, check, count_output_rows, options);
    require_fragment(job.has_value(), "optimized empty result has no fragment source");
    return std::move(*job);
}

std::optional<CompiledQuery> NativeReadPlanningApplication::compile_eligible_fragment(const NativeQuery &query,
        const TableCatalog &fixed, uint32_t partitions, const PlanningCheck &check, bool count_output_rows,
        const NativePlanningOptions &options) const {
    NativePlanningCancellationScope cancellation_scope(check);
    const auto cancellation = cancellation_scope.cancellation();
    require_fragment(!count_output_rows || !query.native_blocks.front().aggregation,
        "output metric requires a row-local projection");
    auto compile = [&]() -> std::optional<CompiledQuery> {
        // Only an explicitly requested SQL counter needs the existing
        // aggregate expression binder. No planning graph escapes this frame.
        execution::metric::SQLMetric::Ptr counter;
        std::optional<TaskMetricsBinding> rows;
        if (count_output_rows) {
            counter = execution::metric::SQLMetrics::create_metric(*context_, "number of output rows");
            const auto request = PlanningRequestContext::capture(context_, sql::internal::SQLConf::create_native_safe());
            execution::PlanningHeapHost owner;
            owner.invoke([&](execution::PlanningOwnerAccess &) {
                auto scope = request.activate_captured();
                duckdb::Connection connection(runtime_->database());
                auto subscription = cancellation.subscribe(connection);
                configure_native_query_dialect(connection, query);
                rows = bind_native_output_rows_metric(connection, counter);
            });
        }
        std::shared_ptr<const ExecutionPlanValidation> validation;
        auto plan = try_compile_fragment_read(query, fixed, *runtime_, partitions, validation,
            fragment_split_provider(options, partitions), std::move(rows), cancellation);
        if (!plan) return std::nullopt;
        CompiledQuery compiled(std::move(*plan));
        compiled.validation = std::move(validation);
        check();
        const auto *writer = validate_read_shape(query, compiled, partitions);
        const auto &markers = fragment_stage(compiled, compiled.result_stage).native_fragment->metrics;
        require_fragment(counter ? markers.size() == 1 && markers.front().binding.accumulator == counter->id() :
            markers.empty(), "fragment Job lost its metric binding");
        auto job = capture_fragment_job_metadata(compiled, context_, writer);
        std::shared_ptr<const scheduler::NativeStageProvenance> result_origin, map_origin;
        for (const auto &source : job->stages) {
            if (source.id == job->result_stage) result_origin = source.provenance;
            else map_origin = source.provenance;
        }
        job->fragment = std::shared_ptr<const FragmentJobBinding>(new FragmentJobBinding(compiled.validation,
            std::move(result_origin), std::move(map_origin)));
        compiled.native_job = std::move(job);
        compiled.result_action_factory = std::make_shared<FragmentActionFactory>(compiled.native_job);
        check();
        return compiled;
    };
    if (util::ThreadContext::is_bound()) return compile();
    auto root = util::ThreadContext::bind_root();
    return compile();
}
} // namespace lemo
