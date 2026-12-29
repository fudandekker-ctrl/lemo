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

// Admit only deterministic, row-local operations. Never infer repeatability
// from the number of tasks or from a successful physical compilation.
bool fixed_filter(const Expression &expression) {
    if (!expression) return false;
    switch (expression->kind) {
    case ExpressionKind::Column:
    case ExpressionKind::Integer:
    case ExpressionKind::Null:
    case ExpressionKind::BooleanLiteral:
    case ExpressionKind::TextLiteral:
    case ExpressionKind::DecimalLiteral:
    case ExpressionKind::DateLiteral:
    case ExpressionKind::DoubleLiteral:
        return expression->children.empty();
    case ExpressionKind::Compare:
    case ExpressionKind::And:
    case ExpressionKind::Or:
    case ExpressionKind::IsNull:
    case ExpressionKind::IsNotNull:
        return std::all_of(expression->children.begin(), expression->children.end(), fixed_filter);
    default:
        return false;
    }
}

const BoundRelation &check_projection(const NativeQuery &query, const TableCatalog &fixed) {
    validate_native_query(query);
    require_fragment(query.relational && query.relational->relations.size() == 1 &&
        query.native_blocks.size() == 1 && !query.native_analysis_only, "fragment Job requires one source");
    const auto &block = query.native_blocks.front();
    const auto &relation = query.relational->relations.front();
    require_fragment(block.kind == NativeQueryKind::Select && !block.is_cte_definition() &&
        !block.aggregation && block.aggregates.empty() && block.groups.empty() && !block.having &&
        block.inputs.size() == 1 && block.inputs.front().kind == NativeQueryInputKind::Existing &&
        block.inputs.front().source == relation.id && !block.inputs.front().sample &&
        block.joins.size() == 1 && !block.joins.front().condition &&
        (!block.filter || fixed_filter(block.filter)) &&
        std::all_of(block.projections.begin(), block.projections.end(), [](const auto &projection) {
            return projection.expression && projection.expression->kind == ExpressionKind::Column;
        }), "fragment Job requires a fixed column projection and deterministic filter");
    const auto found = fixed.find(relation.table);
    require_fragment(found != fixed.end() && found->second.snapshot && !found->second.empty_source &&
        found->second.files.size() + found->second.object_uris.size() == 1,
        "fragment Job requires one pinned file");
    return relation;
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
        const auto task = job_->fragment->task_id;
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
            // One whole-file task always produces one file, even for zero rows.
            // Coordinator selects the Attempt and Worker. QueryService verifies
            // their exact identities against the protected publication.
            if (!delivered.artifact.empty() || delivered.remote_files.size() != 1)
                throw std::logic_error("expected one remote fragment output");
            const auto &file = delivered.remote_files.front();
            if (file.identity.query_id != snapshot->query() || file.identity.stage_id != snapshot->plan().result_stage ||
                file.identity.task_id != task || file.output != 0)
                throw std::logic_error("remote fragment output does not match its task");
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
        uint32_t partitions, const PlanningCheck &check, bool count_output_rows) const {
    check();
    const auto &relation = check_projection(query, fixed);
    auto compile = [&]() {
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
                configure_native_query_dialect(connection, query);
                rows = bind_native_output_rows_metric(connection, counter);
            });
        }
        std::shared_ptr<const ExecutionPlanValidation> validation;
        CompiledQuery compiled(compile_fragment_read(query, fixed, *runtime_, partitions, validation,
            std::move(rows)));
        compiled.validation = std::move(validation);
        check();
        require_fragment(compiled.stages.size() == 1 && compiled.snapshots.size() == 1 &&
            compiled.partition_count == 1, "fragment Job requires a single result task");
        const auto &stage = compiled.stages.front();
        require_fragment(stage.id == compiled.result_stage && stage.exchanges.empty() && !stage.table_output &&
            stage.tasks.size() == 1 && stage.native_fragment && stage.native_variants.empty() &&
            stage.native_fragment->sources.size() == 1 &&
            stage.native_fragment->sources.front().identity == relation.table &&
            stage.native_fragment->sources.front().port == relation.id &&
            stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal &&
            stage_output_schema(stage, compiled.result_port) == scalar_storage_schema(query.native_blocks.front().output_schema),
            "fragment Job changed the fixed projection contract");
        const auto &task = stage.tasks.front();
        require_fragment(task.output_ports.size() == 1 && task.output_ports.front().port == compiled.result_port &&
            task.output_ports.front().layout == OutputLayout::Single,
            "fragment Job requires one result output");
        require_fragment(task.inputs.size() == 1 && !task.inputs.front().range && !task.inputs.front().uri.empty() &&
            task.input_ports.size() == 1 && task.input_ports.front().kind == PartitionReadKind::Source &&
            task.input_ports.front().port == relation.id && task.input_ports.front().inputs == std::vector<uint32_t>{0},
            "fragment Job requires one whole-file source port");
        const auto &markers = stage.native_fragment->metrics;
        require_fragment(counter ? markers.size() == 1 && markers.front().binding.accumulator == counter->id() :
            markers.empty(), "fragment Job lost its metric binding");
        auto job = capture_fragment_job_metadata(compiled, context_);
        job->fragment = std::shared_ptr<const FragmentJobBinding>(new FragmentJobBinding(compiled.validation,
            job->stages.front().provenance, relation.table, relation.id, task.id));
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
