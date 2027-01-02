#include "fragment_job_contract.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/duckdb/projection.hpp"
#include "lemo/cli/query_preparation.hpp"
#include "lemo/plan/projection_transfer.hpp"
#include "lemo/native_planning/task.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/compilation/adaptive_plan.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/native_planning/detail/fragment_read.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/plan/comparison.hpp"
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

// A fragment port has the same producer in every task. The plan proof
// already covers bucket ownership, source ranges and routing.
const PlanStage *check_input(const ExecutionPlan &plan, const PlanStage &reader, uint32_t port,
        PartitionReadKind kind, uint32_t buckets) {
    const PlanStage *writer = nullptr;
    for (const auto &task : reader.tasks) {
        const auto slot = std::find_if(task.input_ports.begin(), task.input_ports.end(),
            [port](const auto &input) { return input.port == port; });
        require_fragment(slot != task.input_ports.end() && slot->kind == kind && !slot->inputs.empty(),
            "fragment Job changed the input port");
        if (kind == PartitionReadKind::Source) continue;
        const auto &input = task.inputs.at(slot->inputs.front());
        require_fragment(slot->inputs.size() == 1 && input.producer && input.shuffle,
            "fragment Job requires one shared read per Exchange port");
        if (!writer) {
            writer = &fragment_stage(plan, input.producer->stage_id);
            require_fragment(writer->exchanges.size() == 1 && !writer->tasks.empty() &&
                writer->native_fragment && writer->native_variants.empty() && !writer->table_output &&
                writer->native_fragment->metrics.empty(), "fragment Job requires a fixed writer");
            const auto &edge = writer->exchanges.front();
            if (kind == PartitionReadKind::Broadcast) {
                require_fragment(edge.kind == ExchangeKind::Broadcast && edge.buckets == 1,
                    "fragment Job requires one complete broadcast");
            } else {
                const auto &keys = reader.native_fragment->partitioning.keys;
                require_fragment(edge.kind == ExchangeKind::Hash && edge.buckets == buckets &&
                    edge.key_fields.size() == 1 && std::find(keys.begin(), keys.end(),
                        NativeHashKey{port, edge.key_fields.front()}) != keys.end(),
                    "fragment Job changed the Hash key");
            }
        }
        const auto &edge = writer->exchanges.front();
        require_fragment(input.producer->stage_id == writer->id && input.producer->port == edge.port &&
            slot->exchange == edge.id && !input.shuffle->map_begin && input.shuffle->map_end == writer->tasks.size() &&
            (kind != PartitionReadKind::Shuffle || input.producer->partition == task.id) &&
            input.shuffle->bucket_end == input.producer->partition + 1,
            "fragment Job requires one complete bucket per Exchange port");
    }
    return writer;
}

// A grouped UNION has two independent EP branches feeding the matching
// result bucket. Neither narrow output introduces a Job Shuffle boundary.
const PlanStage &group_branch(const ExecutionPlan &plan, const PlanStage &result,
        const NativeTaskSource &source, uint32_t buckets) {
    const PlanStage *branch = nullptr;
    for (const auto &task : result.tasks) {
        const auto port = std::find_if(task.input_ports.begin(), task.input_ports.end(),
            [&](const auto &slot) { return slot.port == source.port; });
        require_fragment(port != task.input_ports.end() && port->kind == PartitionReadKind::Narrow &&
            !port->exchange && port->inputs.size() == 1, "fragment Job requires a narrow group output");
        const auto &input = task.inputs.at(port->inputs.front());
        require_fragment(input.producer && !input.shuffle && input.producer->task_id == task.id &&
            !input.producer->partition && !input.producer->port, "fragment Job changed the group bucket");
        if (!branch) branch = &fragment_stage(plan, input.producer->stage_id);
        require_fragment(input.producer->stage_id == branch->id, "fragment Job changed the group branch");
    }
    require_fragment(branch && branch->native_fragment && !branch->table_output && branch->native_variants.empty() &&
        branch->exchanges.empty() && branch->native_fragment->metrics.empty() && branch->tasks.size() == buckets &&
        branch->native_fragment->partitioning.scope == NativePartitionScope::HashAggregate &&
        branch->native_fragment->partitioning.keys.size() == 1 && branch->native_fragment->sources.size() == 1 &&
        stage_output_schema(*branch, 0) == source.schema, "fragment Job changed an independent grouping");
    return *branch;
}

// Check both reads before deduplicating the Job parent. Equal keys alone
// cannot establish sharing, and a valid first reader cannot vouch for another.
const PlanStage &shared_writer(const ExecutionPlan &plan, const PlanStage &result, bool join, uint32_t buckets) {
    const auto &fragment = *result.native_fragment;
    require_fragment(result.tasks.size() == buckets && fragment.sources.size() == 2 &&
        fragment.sources.front().port != fragment.sources.back().port &&
        plan.stages.size() == (join ? 2u : 4u) &&
        (join ? fragment.partitioning.scope == NativePartitionScope::HashJoin &&
            fragment.partitioning.keys.size() == 2 : fragment.partitioning.scope == NativePartitionScope::UnionLocal),
        "fragment Job changed its shared readers");
    const PlanStage *writer = nullptr;
    const PlanStage *first_branch = nullptr;
    for (const auto &source : fragment.sources) {
        const auto &reader = join ? result : group_branch(plan, result, source, buckets);
        if (!join) {
            require_fragment(first_branch != &reader, "fragment Job repeated a group branch");
            first_branch = &reader;
        }
        const auto &ref = join ? source : reader.native_fragment->sources.front();
        const auto *parent = check_input(plan, reader, ref.port, PartitionReadKind::Shuffle, buckets);
        require_fragment(parent && (!writer || writer == parent) &&
            stage_output_schema(*parent, parent->exchanges.front().port) == ref.schema,
            "fragment Job changed the shared Hash producer");
        writer = parent;
    }
    return *writer;
}

} // namespace

void fragment_job_detail::ReadContract::add_source(const BoundRelation &relation) {
    require_fragment(relation.definition.snapshot.has_value(), "fragment Job requires a pinned source");
    sources_.push_back({{relation.id, relation.table, scalar_storage_schema(relation.definition.schema)},
        *relation.definition.snapshot});
}

fragment_job_detail::ReadContract::ReadContract(const BoundRelation &source, const LogicalSchema &output,
        std::optional<uint32_t> group_ordinal, const BoundRelation *right, JoinStrategy requested,
        std::optional<std::pair<size_t, size_t>> join_keys, bool shared)
    : output_(scalar_storage_schema(output)), group_ordinal_(group_ordinal), join_keys_(join_keys),
      aggregation_(group_ordinal.has_value()),
      shared_(shared), shared_join_(shared && join_keys.has_value()), strategy_(JoinStrategy::Auto) {
    if (shared_join_) {
        require_fragment(!right && !group_ordinal_ && join_keys_->first == join_keys_->second &&
            join_keys_->first < source.definition.schema.size() && requested != JoinStrategy::BroadcastRight,
            "invalid shared join contract");
        strategy_ = requested;
    } else if (shared_) {
        require_fragment(group_ordinal_ && !right && *group_ordinal_ < source.definition.schema.size(),
            "invalid shared grouping contract");
    }
    add_source(source);
    if (right) {
        require_fragment(join_keys_.has_value(), "missing bound Join keys");
        if (group_ordinal_)
            require_fragment(*group_ordinal_ < source.definition.schema.size() + right->definition.schema.size(),
                "invalid bound Join grouping key");
        add_source(*right);
        strategy_ = requested;
        if (requested == JoinStrategy::BroadcastRight) broadcast_ = NativeBroadcastJoin{right->id, source.id};
    }
}

fragment_job_detail::ReadContract::ReadContract(const NativeQuery &query, JoinStrategy requested) {
    StartupTrace timing("master", "fragment.capture_contract");
    const auto &root = query.native_blocks.back();
    output_ = scalar_storage_schema(root.output_schema);
    aggregation_ = root.aggregation;
    shared_ = query.native_blocks.front().materialized;
    shared_join_ = shared_ && root.kind == NativeQueryKind::Select;
    for (const auto &relation : query.relational->relations) add_source(relation);
    strategy_ = has_join() ? requested : JoinStrategy::Auto;
    if (strategy_ == JoinStrategy::BroadcastRight) {
        const auto &join_node = root.joins.at(root.join_root - 1);
        const auto port = [&](uint32_t node) {
            return root.inputs.at(root.joins.at(node - 1).source - 1).source;
        };
        broadcast_ = NativeBroadcastJoin{port(join_node.right), port(join_node.left)};
    }
}

// A grouped Join can consume the original inputs itself or read a re-keyed intermediate.
std::vector<NativeCompiledStage> fragment_job_detail::ReadContract::compile_stages(
        const ExecutionPlan &plan, uint32_t buckets, const std::vector<NativeTaskSource> &eliminated_scans) const {
    using Scope = NativePartitionScope;
    const auto &result = fragment_stage(plan, plan.result_stage);
    std::vector<NativeCompiledStage> stages;
    NativeCompiledStage target;
    target.execution_stage = result.id;
    target.output_port = plan.result_port;
    const bool join = sources_.size() == 2;
    const bool broadcast = broadcast_.has_value();
    const bool hash = !broadcast && plan.stages.size() > 1;
    require_fragment(plan.snapshots.size() == sources_.size() && result.exchanges.empty() && !result.table_output &&
        result.native_fragment && result.native_variants.empty() && result.tasks.empty() == !eliminated_scans.empty() &&
        result.tasks.size() == plan.partition_count &&
        stage_output_schema(result, plan.result_port) == output_,
        "fragment Job changed the fixed result contract");
    if (!eliminated_scans.empty()) {
        const auto &fragment = *result.native_fragment;
        require_fragment(!shared_ && (row_local() || group_ordinal_ || join_keys_) &&
            eliminated_scans.size() == sources_.size() && plan.stages.size() == 1 && !plan.result_port &&
            fragment.partitioning.scope == Scope::RowLocal && fragment.sources.empty() &&
            result.shuffle_reads.empty() && fragment.metrics.empty(), "invalid empty fragment Job");
        for (size_t i = 0; i < sources_.size(); ++i) {
            const auto &expected = sources_[i];
            const auto &scan = eliminated_scans[i];
            require_fragment(plan_comparison_detail::Comparison::same(plan.snapshots[i], expected.snapshot) &&
                scan.port == expected.input.port && scan.identity == expected.input.identity &&
                scan.schema == expected.input.schema, "empty fragment Job changed its pinned source");
        }
        stages.push_back(std::move(target));
        return stages;
    }
    for (const auto &task : result.tasks) {
        require_fragment(task.output_ports.size() == 1 && task.output_ports.front().port == plan.result_port &&
            task.output_ports.front().layout == OutputLayout::Single &&
            task.input_ports.size() == result.native_fragment->sources.size(), "fragment Job changed the result ports");
    }

    const PlanStage *intermediate = nullptr;
    if (join && aggregation_ && result.native_fragment->sources.size() == 1) {
        const auto &group = *result.native_fragment;
        const auto &source = group.sources.front();
        require_fragment(group.partitioning.scope == Scope::HashAggregate && group.partitioning.keys.size() == 1 &&
            result.tasks.size() == buckets, "fragment Job changed the final grouping");
        intermediate = check_input(plan, result, source.port, PartitionReadKind::Shuffle, buckets);
        require_fragment(intermediate && stage_output_schema(*intermediate, intermediate->exchanges.front().port)
            == source.schema, "fragment Job changed the intermediate schema");
    }
    const auto *cte = shared_ && hash ?
        &shared_writer(plan, result, shared_join_, buckets) : nullptr;
    const auto &reader = cte ? *cte : intermediate ? *intermediate : result;
    const auto &sources = reader.native_fragment->sources;
    const auto &contract = reader.native_fragment->partitioning;
    require_fragment(sources.size() == sources_.size(), "fragment Job changed the number of inputs");
    if (shared_) {
        require_fragment(!broadcast && (hash || (strategy_ == JoinStrategy::Auto && result.tasks.size() == 1)),
            "fragment Job requires a complete local CTE or shared Hash");
    } else if (broadcast) {
        require_fragment(join && bool(intermediate) == aggregation_ && contract.scope == Scope::MapPipeline &&
            contract.probe_port == broadcast_->probe_port && contract.build_ports.size() == 1 &&
            contract.build_ports.front() == broadcast_->build_port, "fragment Job changed the broadcast roles");
    } else {
        const bool fused = join && aggregation_ && !intermediate;
        const auto scope = fused ? Scope::HashJoinAggregate : join ? Scope::HashJoin :
            aggregation_ ? Scope::HashAggregate : Scope::RowLocal;
        // A complete local Join may group on any key without a partitioning proof.
        require_fragment(contract.scope == scope || (fused && !hash && contract.scope == Scope::Single),
            "fragment Job changed the computation scope");
        // A complete single-task plan may have no hash contract at all.
        if (join_keys_ && contract.scope != Scope::Single) {
            const auto matches = [&](const NativeTaskSource &source, size_t position) {
                return position < source.schema.size() &&
                    std::any_of(contract.keys.begin(), contract.keys.end(), [&](const auto &key) {
                        return key.port == source.port && key.field == position;
                    });
            };
            require_fragment(contract.keys.size() == 2 && matches(sources_[0].input, join_keys_->first) &&
                matches(sources_[1].input, join_keys_->second), "fragment Job changed the bound Join keys");
        }
        if (join_keys_ && group_ordinal_ && fused && hash) {
            const auto width = sources_.front().input.schema.size();
            require_fragment(*group_ordinal_ == join_keys_->first ||
                *group_ordinal_ == width + join_keys_->second, "fragment Job reused an unrelated Join key");
        }
        if (group_ordinal_ && !join) {
            const auto &input = sources_.front().input;
            require_fragment(*group_ordinal_ < input.schema.size() && contract.keys.size() == 1 &&
                contract.keys.front() == NativeHashKey{input.port, *group_ordinal_},
                "fragment Job changed the bound grouping key");
        }
        if (hash) {
            require_fragment((join || aggregation_) && reader.tasks.size() == buckets &&
                contract.keys.size() == sources_.size(), "fragment Job changed the Hash domain");
        } else {
            require_fragment(strategy_ != JoinStrategy::Shuffle && ((!join && !aggregation_) ||
                reader.tasks.size() == 1), "fragment Job requires a complete local input");
        }
    }

    // check_input has already verified the Exchange coordinates on every
    // task. A narrow grouped branch contributes its shared writer only.
    const auto append_writer = [&](const PlanStage &writer) {
        const auto &edge = writer.exchanges.at(0);
        const auto id = static_cast<int32_t>(stages.size());
        auto &stage = stages.emplace_back();
        stage.id = id;
        stage.execution_stage = writer.id;
        stage.output_port = edge.port;
        stage.exchange = edge.id;
        stage.broadcast = edge.kind == ExchangeKind::Broadcast;
        return id;
    };
    bool split_scan = false;
    for (const auto &expected : sources_) {
        const auto &input = expected.input;
        const auto matches = [&](const NativeTaskSource &source) {
            return source.port == input.port && source.identity == input.identity && source.schema == input.schema;
        };
        require_fragment(std::any_of(plan.snapshots.begin(), plan.snapshots.end(), [&](const auto &snapshot) {
                return plan_comparison_detail::Comparison::same(snapshot, expected.snapshot);
            }) && std::any_of(sources.begin(), sources.end(), matches),
            "fragment Job changed a pinned source");
        const bool build = broadcast && input.port == contract.build_ports.front();
        const auto kind = hash ? PartitionReadKind::Shuffle :
            build ? PartitionReadKind::Broadcast : PartitionReadKind::Source;
        const auto *writer = cte ? cte : check_input(plan, reader, input.port, kind, buckets);
        if (!writer) continue;
        require_fragment(writer->native_fragment->partitioning.scope == Scope::RowLocal &&
            writer->native_fragment->sources.size() == 1 && matches(writer->native_fragment->sources.front()),
            "fragment Job requires a fixed scan writer");
        for (const auto &scan : writer->tasks) {
            require_fragment(scan.input_ports.size() == 1 && scan.input_ports.front().port == input.port &&
                scan.input_ports.front().kind == PartitionReadKind::Source &&
                scan.input_ports.front().inputs.size() == scan.inputs.size(), "fragment writer changed scan port");
        }
        split_scan |= writer->tasks.size() > 1;
        const auto id = append_writer(*writer);
        // Keep logical read order even if the Catalog supplied the two
        // relations in reverse. Stage ids still follow source registration.
        if (!target.parents.empty() && reader.tasks.front().input_ports.front().port == input.port)
            target.parents.insert(target.parents.begin(), id);
        else target.parents.push_back(id);
    }
    if (hash && strategy_ == JoinStrategy::Auto)
        require_fragment(split_scan, "fragment Job added a redundant scan exchange");
    if (intermediate) {
        const auto id = append_writer(*intermediate);
        stages.back().parents = std::move(target.parents);
        target.parents = {id};
    }
    target.id = static_cast<int32_t>(stages.size());
    stages.push_back(std::move(target));
    if (!cte) require_fragment(plan.stages.size() == stages.size(), "fragment Job has unexpected writers");
    return stages;
}

namespace {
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
        // Observation never authorizes replanning. The original fragment
        // binding alone may permit coalescing the final read.
        const auto &adaptive = definition.adaptive;
        require_fragment(!definition.result_action_factory && !definition.preparation &&
            !definition.adaptive_controller && definition.cache_generations.empty() && !job_->make_result_observer &&
            (!adaptive || (adaptive->materialization_observer && adaptive->regions.empty() && !adaptive->encode &&
                !adaptive->select_equi_join && !adaptive->shuffle_read_policy)),
            "unexpected fragment execution attachment");

        const auto snapshot = definition.plan;
        const auto coalesce = job_->fragment->coalesce_result;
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
        if (!completion->finished || !receipt || !receipt->definition || !receipt->stage_round ||
            receipt->remote != remote || receipt->publication.bytes != delivered.bytes ||
            receipt->publication.sha256 != delivered.sha256)
            throw std::logic_error("fragment action did not observe its published result");
        // Only the observer created above for this execution receives the
        // installed snapshot from NativeJobExecution::published.
        const auto &final = receipt->definition;
        const auto &stage = fragment_stage(final->plan(), final->plan().result_stage);
        if (final != snapshot && (!coalesce || *coalesce != stage.id || final->query() != snapshot->query() ||
                final->plan().result_port != snapshot->plan().result_port || stage.shuffle_reads.size() != 1 ||
                stage.shuffle_reads.front().revision != 1 ||
                stage.tasks.size() >= fragment_stage(snapshot->plan(), *coalesce).tasks.size()))
            throw std::logic_error("fragment action received an unexpected result revision");
        if (stage.tasks.empty() || delivered.sealed_empty) {
            if (final != snapshot || !stage.tasks.empty() || !delivered.sealed_empty ||
                !delivered.artifact.empty() || !delivered.remote_files.empty())
                throw std::logic_error("fragment empty publication does not match its result stage");
            return delivered;
        }
        if (remote) {
            // Coordinator omits empty outputs unless every task was empty.
            // The protected QueryService handoff checks exact winning attempts,
            // owners and digests. Check membership and order in the result DAG.
            if (!delivered.artifact.empty() || delivered.remote_files.empty())
                throw std::logic_error("expected remote fragment outputs");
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

std::string export_bound_projection(const BoundProjectionView &binding) {
    const auto &source = binding.source;
    require_fragment(source.id == 1 && source.definition.snapshot.has_value(), "expected a bound source");
    std::optional<NativeFragmentSource> right;
    if (binding.right) {
        const auto &other = *binding.right;
        require_fragment(other.id == 2 && other.table != source.table && other.definition.snapshot.has_value(),
            "expected a distinct second bound source");
        right = native_source_definition({other.id, other.table, scalar_storage_schema(other.definition.schema)});
    }
    return NativeProjectionPlan(binding.plan,
        native_source_definition({source.id, source.table, scalar_storage_schema(source.definition.schema)}),
        binding.output, binding.environment, right ? &*right : nullptr).release_bytes();
}

std::shared_ptr<const BoundProjectionRead> NativeReadPlanningApplication::import_projection(
        const VerifiedProjection &input) {
    return std::make_shared<BoundProjectionRead>(input);
}

std::shared_ptr<const BoundProjectionRead> NativeReadPlanningApplication::try_capture_projection(
        duckdb::LogicalOperator &root, const std::string &environment, const DuckDBProjection &projection,
        const BoundRelation &source, const LogicalSchema &output, const TableCatalog &fixed, uint32_t partitions,
        const NativePlanningOptions &options, const PartitionFileSelectors &selectors) const {
    if (!fragment_policy_allows(partitions, options, selectors) ||
        (projection.shared_join() && !options.allows_shared_join())) return {};
    return BoundProjectionRead::try_capture(root, environment, projection, source, output, fixed);
}

CompiledQuery NativeReadPlanningApplication::compile_projection_job(const BoundProjectionRead &input,
        const ProjectionSources &sources, uint32_t partitions, const PlanningCheck &check, const NativePlanningOptions &options,
        const PartitionFileSelectors &selectors, ProjectionColumns *statistics) const {
    check();
    require_fragment(fragment_policy_allows(partitions, options, selectors) &&
        (!input.right() || !options.optimizer.disabled(NativeOptimizerRule::JoinOrder)),
        "projection policy changed after capture");
    const auto compile = [&] {
        NativePlanningCancellationScope scope(check);
        FragmentReadProof proof;
        std::vector<size_t> references;
        auto plan = compile_bound_projection(input, sources, *runtime_, partitions, proof,
            native_preparation_detail::fragment_split_provider(options, partitions), scope.cancellation(),
            statistics ? &references : nullptr, options.join_strategy, options.reuse_hash_partitioning,
            options.allows_shared_join());
        const fragment_job_detail::ReadContract contract(input.source(), input.plan().output(), proof.group_ordinal,
            input.right(), options.join_strategy, proof.join_keys, proof.shared);
        if (statistics) {
            *statistics = ProjectionColumns{input.source().table, {}, proof.group_ordinal};
            statistics->filtered = proof.filtered;
            if (proof.join_keys) {
                // Both sides of a shared read keep their own statistics
                // ordinals, but point at the same pinned table and snapshot.
                const auto *right = proof.shared ? &input.source() : input.right();
                const auto [left_key, right_key] = *proof.join_keys;
                statistics->join.emplace(ProjectionColumns::Join{right->table, left_key, right_key, {}});
                const auto width = input.source().definition.schema.size();
                if (statistics->group_ordinal && *statistics->group_ordinal >= width) {
                    statistics->join->right_group_ordinal = *statistics->group_ordinal - width;
                    statistics->group_ordinal.reset();
                }
                for (const auto ordinal : references) {
                    if (ordinal < width) statistics->ordinals.push_back(ordinal);
                    else statistics->join->ordinals.push_back(ordinal - width);
                }
            } else statistics->ordinals = std::move(references);
        }
        auto job = finish_fragment_job(std::move(plan), std::move(proof), contract, partitions, check, options, {});
        return job;
    };
    if (util::ThreadContext::is_bound()) return compile();
    auto root = util::ThreadContext::bind_root();
    return compile();
}

bool NativeReadPlanningApplication::is_fragment_candidate(const NativeQuery &query,
        const TableCatalog &fixed, uint32_t partitions, const NativePlanningOptions &options,
        const PartitionFileSelectors &selectors) const {
    using native_query_detail::fragment::TypedRead;
    return fragment_rules_allow(query, partitions, options, selectors) &&
        TypedRead::admit(native_query_detail::CheckedRead(query), fixed, partitions,
            TypedRead::Scope::Job, {}).has_value();
}

CompiledQuery NativeReadPlanningApplication::compile_fragment_job(const NativeQuery &query, const TableCatalog &fixed,
        uint32_t partitions, const PlanningCheck &check, bool count_output_rows,
        const NativePlanningOptions &options) const {
    check();
    constexpr auto ineligible = "fragment Job requires an eligible pinned projection, grouping or equi-join";
    require_fragment(fragment_rules_allow(query, partitions, options, {}), ineligible);
    const native_query_detail::CheckedRead checked(query);
    auto job = compile_fragment_candidate(checked, fixed, partitions, check, count_output_rows, options);
    require_fragment(job.has_value(), "fragment Job requires an admitted plan");
    return std::move(*job);
}

std::optional<CompiledQuery> NativeReadPlanningApplication::compile_fragment_candidate(
        const native_query_detail::CheckedRead &checked, const TableCatalog &fixed,
        uint32_t partitions, const PlanningCheck &check, bool count_output_rows,
        const NativePlanningOptions &options) const {
    NativePlanningCancellationScope cancellation_scope(check);
    const auto cancellation = cancellation_scope.cancellation();
    using native_query_detail::fragment::TypedRead;
    const auto read = TypedRead::admit(checked, fixed, partitions, TypedRead::Scope::Job, cancellation);
    if (!read) return std::nullopt;
    require_fragment(!count_output_rows || read->row_local(), "output metric requires a row-local projection");
    // Freeze independent expectations before any compilation or split callback.
    const fragment_job_detail::ReadContract contract(checked.query(), options.join_strategy);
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
                configure_native_query_dialect(connection, checked.query());
                rows = bind_native_output_rows_metric(connection, counter);
            });
        }
        FragmentReadProof proof;
        auto plan = read->compile(*runtime_, proof, native_preparation_detail::fragment_split_provider(options, partitions),
            std::move(rows), cancellation, contract.strategy(), options.reuse_hash_partitioning);
        if (!plan) return std::nullopt;
        return finish_fragment_job(std::move(*plan), std::move(proof), contract, partitions, check, options,
            counter ? std::optional<int64_t>(counter->id()) : std::nullopt);
    };
    if (util::ThreadContext::is_bound()) return compile();
    auto root = util::ThreadContext::bind_root();
    return compile();
}

CompiledQuery NativeReadPlanningApplication::finish_fragment_job(ExecutionPlan plan, FragmentReadProof proof,
        const fragment_job_detail::ReadContract &contract, uint32_t partitions, const PlanningCheck &check,
        const NativePlanningOptions &options, std::optional<int64_t> counter) const {
    CompiledQuery compiled(std::move(plan));
    compiled.validation = std::move(proof.validation);
    check();
    auto stages = contract.compile_stages(compiled, partitions, proof.eliminated_scans);
    const auto &result = fragment_stage(compiled, compiled.result_stage);
    const auto &markers = result.native_fragment->metrics;
    require_fragment(counter ? markers.size() == 1 && markers.front().binding.accumulator == *counter :
        markers.empty(), "fragment Job lost its metric binding");
    auto job = fragment_job_detail::capture_fragment_job_metadata(compiled, context_, std::move(stages));
    std::shared_ptr<const scheduler::NativeStageProvenance> result_origin;
    FragmentJobBinding::Writers origins;
    for (const auto &source : job->stages) {
        if (source.id == job->result_stage) result_origin = source.provenance;
        else require_fragment(origins.emplace(std::make_pair(source.execution_stage, source.output_port),
            source.provenance).second, "fragment Job repeated a writer");
    }
    std::optional<uint32_t> coalesce;
    if (options.coalesce_fragment_result && options.adaptive_coalesce && result.tasks.size() > 1 &&
        result.shuffle_reads.size() == 1) {
        // ReadContract::compile_stages proved the full map domain on each port.
        // Shared aliases are two reads of the same selected Hash output.
        const auto &read = result.shuffle_reads.front();
        const auto scope = result.native_fragment->partitioning.scope;
        const bool group = !contract.has_join() && !contract.shared() && scope == NativePartitionScope::HashAggregate &&
            origins.size() == 1 && read.inputs.size() == 1;
        const bool hash_join = contract.has_join() && scope == NativePartitionScope::HashJoin &&
            origins.size() == (contract.shared() ? 1u : 2u) && read.inputs.size() == 2;
        if ((group || hash_join) && !read.revision && read.tasks.size() == result.tasks.size())
            coalesce = result.id;
    }
    job->fragment = std::shared_ptr<const FragmentJobBinding>(new FragmentJobBinding(compiled.validation,
        std::move(result_origin), std::move(origins), coalesce));
    compiled.native_job = std::move(job);
    compiled.result_action_factory = std::make_shared<FragmentActionFactory>(compiled.native_job);
    check();
    return compiled;
}
} // namespace lemo
