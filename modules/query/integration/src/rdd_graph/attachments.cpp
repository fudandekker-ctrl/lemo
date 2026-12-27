#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/startup_trace.hpp"
#include "../native_rdd_graph_compiler.hpp"
#include "input_analysis.hpp"
#include "computation_records.hpp"
#include "../native_rdd_execution_internal.hpp"
#include "../source_join_coalescing.hpp"
#include "../range_compilation_reuse.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/plan/broadcast_coverage.hpp"
#include "lemo/plan/shared_shuffle.hpp"
#include "lemo/rdd/shuffle_dependency.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/scalar_eval.hpp"
#include <algorithm>
#include <map>
#include <set>
#include <tuple>

namespace lemo {
namespace p = physical;
namespace pc = p::compilation;
namespace e = execution;
namespace c = catalyst;
using namespace native_rdd_execution_detail;
namespace {
// Only row-local, deterministic and non-throwing steps may precede a
// filtered scan. On the build side the same restriction ensures that a
// retry cannot choose different keys (e.g. an unordered LIMIT).
auto stable_scan(NativeBatchPlanningRDD::Ptr source_input) {
    auto access = e::CurrentAccess::get();
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source_input)) {
        const auto node = narrow->region();
        if (!access.cast<const e::ProjectExec>(node) && !access.cast<const e::FilterExec>(node)) break;
        const auto expressions = node->expressions();
        if (std::any_of(expressions.begin(), expressions.end(),
                [](const auto &expr) { return !expr->deterministic() || expr->throwable(); })) break;
        source_input = narrow->parent();
    }
    return access.cast<const NativeDataSourcePlanningRDD>(source_input);
}

// PG can introduce fresh expression IDs for subquery outputs. Only a
// direct reference (possibly renamed) proves the same grouping key.
c::AttributePtr scan_key(NativeBatchPlanningRDD::Ptr input, c::AttributePtr key) {
    auto access = e::CurrentAccess::get();
    while (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(input)) {
        if (const auto project = access.cast<const e::ProjectExec>(narrow->region())) {
            const auto items = project->project_list();
            const auto item = std::find_if(items.begin(), items.end(),
                [&](const auto &expr) { return expr->expr_id() == key->expr_id(); });
            if (item == items.end()) return {};
            const auto alias = access.cast<const c::Alias>(*item);
            key = alias ? access.cast<const c::AttributeReference>(alias->child()) :
                          access.cast<const c::AttributeReference>(*item);
            if (!key) return {};
        } else if (!access.cast<const e::FilterExec>(narrow->region())) return {};
        input = narrow->parent();
    }
    return key;
}

// The probe may cross one existing Hash Exchange. Reject fan-out in both
// planning lineage and the final fused graph, including shared Exchange reads.
bool exclusive_scan_shuffle(const PlanStage &scan, uint32_t source_port, const StorageSchema &source_schema,
        const std::vector<PlanStage> &stages, uint32_t join_stage) {
    if (scan.exchanges.size() != 1 || scan.exchanges.front().kind != ExchangeKind::Hash ||
        !scan.native_fragment || !scan.native_variants.empty() || scan.table_output ||
        scan.native_fragment->sources.size() != 1 || scan.native_fragment->sources.front().port != source_port ||
        scan.native_fragment->sources.front().schema != source_schema) return false;
    for (const auto &task : scan.tasks)
        if (task.input_ports.size() != 1) return false;
    for (const auto &stage : stages) for (const auto &task : stage.tasks) {
        unsigned reads = 0;
        for (const auto &port : task.input_ports) {
            if (port.kind == PartitionReadKind::Source || port.kind == PartitionReadKind::Narrow ||
                port.exchange != scan.exchanges.front().id) continue;
            if (port.kind != PartitionReadKind::Shuffle || stage.id != join_stage) return false;
            ++reads;
        }
        if (stage.id == join_stage && reads != 1) return false;
    }
    return true;
}

std::vector<NativeBroadcastPartitionPruning> broadcast_scan_candidates(
        const InputAnalysis &inputs, const ComputationDescription &description,
        const std::map<p::NodeId,uint32_t> &computation_ids,
        const std::map<std::pair<uint32_t,uint32_t>,uint32_t> &native_ports,
        const p::LoweringResult &lowered, std::vector<NativeBroadcastRowFilter> &row_filters) {
    std::vector<NativeBroadcastPartitionPruning> result;
    if (native_ports.empty()) return result;
    auto access = e::CurrentAccess::get();
    std::vector<size_t> consumers(inputs.lineage.size(), 0);
    for (const auto &region : inputs.lineage)
        for (auto parent : region.parents) ++consumers.at(parent);
    // Each source scan can bind only its one manifest identity field, even
    // when several direct equi keys qualify. Budget scans, not alternatives.
    size_t eligible_scans = 0;
    for (size_t i = 0; i < inputs.lineage.size(); ++i) {
        const auto &region = inputs.lineage[i];
        const auto join = access.cast<const NativeBroadcastJoinPlanningRDD>(region.boundary);
        if (!join || region.root != region.boundary || join->is_nested_loop() || join->has_computed_keys()) continue;
        const auto actual = access.cast<const e::joins::BroadcastHashJoinExec>(join->region());
        if (!actual) continue;
        const bool prune_probe = join->sides().stream_index == 0
            ? c::JoinSelectionHelper::can_prune_left(actual->join_type())
            : c::JoinSelectionHelper::can_prune_right(actual->join_type());
        if (!prune_probe) continue;
        const auto probe_keys = join->key_ordinals(false);
        const auto build_keys = join->key_ordinals(true);
        if (probe_keys.empty() || probe_keys.size() != build_keys.size()) continue;
        if (!join->build()->region()->exists([&](const auto &node) {
                const auto filter = access.cast<const e::FilterExec>(node);
                return filter && c::PredicateHelper::is_likely_selective(filter->condition());
            })) continue;

        auto source_input = join->stream();
        auto probe_output = source_input->region()->output();
        auto source_region = region.parents.at(join->sides().stream_index);
        // GROUP BY may rename the merged key in a separate Project.
        // Keep the ordinary scan and direct shuffle paths unchanged.
        if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(source_input);
                narrow && access.cast<const NativeAggregatePlanningRDD>(narrow->parent())) {
            const auto &projection = inputs.lineage.at(source_region);
            if (!access.cast<const e::ProjectExec>(narrow->region()) || probe_output.size() != 1 ||
                projection.root != narrow || projection.boundary != narrow->parent() ||
                projection.parents.size() != 1 || consumers.at(source_region) != 1) continue;
            const auto key = scan_key(narrow, probe_output.front());
            source_input = narrow->parent();
            probe_output = source_input->region()->output();
            if (!key || probe_output.size() != 1 || key->expr_id() != probe_output.front()->expr_id()) continue;
            source_region = projection.parents.front();
        }
        // GlobalKeys certifies an unchanged key tuple from a specific LocalKeys
        // producer. Both roles can also carry aggregate states, so exclude those.
        const auto grouped = access.cast<const NativeAggregatePlanningRDD>(source_input);
        const auto shuffle = access.cast<const NativeShuffledPlanningRDD>(grouped ? grouped->parent() : source_input);
        if (grouped && (!shuffle || probe_keys.size() != 1 || probe_output.size() != 1 ||
                grouped->phase_binding()->phase() != c::AggregateMode::PartialMerge ||
                grouped->phase_binding()->distinct_role() != NativeCountDistinctRole::GlobalKeys ||
                !grouped->phase_binding()->request().aggregate_expressions.empty())) continue;
        if (!shuffle && eligible_scans >= 16) continue;
        if (shuffle) {
            if (grouped) {
                const auto &merge = inputs.lineage.at(source_region);
                if (merge.root != grouped || merge.boundary != grouped || merge.parents.size() != 1 ||
                    consumers.at(source_region) != 1) continue;
                source_region = merge.parents.front();
                source_input = shuffle;
            }
            const auto &reader = inputs.lineage.at(source_region);
            if (!access.cast<const c::Inner>(actual->join_type()) || !shuffle->hash_binding() ||
                shuffle->partition_specs().size() != size_t(shuffle->handle()->num_partitions()) ||
                reader.root != source_input ||
                reader.boundary != source_input || reader.parents.size() != 1 ||
                consumers.at(source_region) != 1 || row_filters.size() >= 16) continue;
            const auto build_scan = stable_scan(join->build());
            if (!build_scan || build_scan->cache_generation()) continue;
            source_region = reader.parents.front();
            source_input = shuffle->parent();
            if (grouped) {
                const auto partial = grouped->phase_binding()->distinct_producer();
                const auto &local = inputs.lineage.at(source_region);
                if (!partial || partial != source_input || local.root != partial || local.boundary != partial ||
                    local.parents.size() != 1 || consumers.at(source_region) != 1 ||
                    partial->phase_binding()->phase() != c::AggregateMode::Partial ||
                    partial->phase_binding()->distinct_role() != NativeCountDistinctRole::LocalKeys ||
                    !partial->phase_binding()->request().aggregate_expressions.empty()) continue;
                source_input = partial->parent();
                source_region = local.parents.front();
            }
        }
        const auto source = stable_scan(source_input);
        if (!source || source->cache_generation() || (!shuffle && !source->input()->definition().snapshot)) continue;
        const auto &source_schema = source->source_schema();
        const auto source_output = source->region()->output();

        // A shared or separately materialized probe might also feed a path
        // that needs rows rejected by this join.
        if (inputs.lineage.at(source_region).boundary != source || consumers.at(source_region) != 1) continue;
        const auto source_node = description.outputs.at(source_region).ref.node;
        const auto source_computation = computation_ids.find(source_node);
        if (source_computation == computation_ids.end()) continue;
        const auto &build_output = description.outputs.at(region.parents.at(join->sides().build_index));
        const auto broadcast = std::find_if(description.job_broadcasts.begin(), description.job_broadcasts.end(),
            [&](const auto &entry) { return entry.build == join->declaration().parent(); });
        if (broadcast == description.job_broadcasts.end()) continue;
        const auto &stages = lowered.execution.stages;
        const PlanStage *producer = nullptr;
        uint32_t build_port = 0;
        for (const auto &stage : stages) for (const auto &edge : stage.exchanges)
            if (edge.kind == ExchangeKind::Broadcast && edge.id == broadcast->exchange) {
                producer = &stage;
                build_port = edge.port;
            }
        if (!producer) continue;
        const auto schema = stage_output_schema(*producer, build_port);
        if (schema.size() > 256 || std::any_of(schema.begin(), schema.end(),
                [](const auto &field) { return internal_storage_type(field.type); })) continue;

        const auto source_port = native_ports.find({source_computation->second, 0});
        const auto join_computation = computation_ids.find(description.outputs.at(i).ref.node);
        if (source_port == native_ports.end() || join_computation == computation_ids.end()) continue;
        const auto join_port = native_ports.find({join_computation->second, join->sides().build_index});
        if (join_port == native_ports.end()) continue;

        std::optional<std::pair<uint32_t,uint32_t>> target;
        std::set<uint32_t> tasks;
        bool ambiguous = false;
        for (const auto &trace : lowered.input_origins) {
            if (trace.origin.computation != source_computation->second || trace.origin.port != source_port->second) continue;
            const auto slot = std::make_pair(trace.stage, trace.port);
            if ((target && *target != slot) || !tasks.insert(trace.task).second) {
                ambiguous = true;
                break;
            }
            target = slot;
        }
        if (!target || ambiguous || target->first == producer->id) continue;
        const auto scan = std::find_if(stages.begin(), stages.end(),
            [&](const auto &stage) { return stage.id == target->first; });
        if (scan == stages.end() || scan->tasks.size() != tasks.size() ||
            !std::all_of(scan->tasks.begin(), scan->tasks.end(), [&](const auto &task) {
                return tasks.count(task.id) && std::any_of(task.input_ports.begin(), task.input_ports.end(),
                    [&](const auto &port) { return port.kind == PartitionReadKind::Source && port.port == target->second; });
            })) continue;
        std::set<uint32_t> join_tasks;
        std::optional<uint32_t> join_stage;
        for (const auto &trace : lowered.input_origins) {
            if (!shuffle && trace.stage != target->first) continue;
            if (trace.origin.computation != join_computation->second || trace.origin.port != join_port->second) continue;
            if (join_stage && *join_stage != trace.stage) { ambiguous = true; break; }
            join_stage = trace.stage;
            join_tasks.insert(trace.task);
        }
        if (!join_stage || ambiguous) continue;
        const auto consumer = std::find_if(stages.begin(), stages.end(),
            [&](const auto &stage) { return stage.id == *join_stage; });
        if (consumer == stages.end() || consumer->tasks.size() != join_tasks.size() ||
            !std::all_of(consumer->tasks.begin(), consumer->tasks.end(), [&](const auto &task) {
                return join_tasks.count(task.id) && consumes_complete_broadcast(task, *producer, build_port, broadcast->exchange);
            })) continue;
        if (shuffle) {
            if (scan->id == *join_stage || source_schema.size() > 256 ||
                std::any_of(source_schema.begin(), source_schema.end(),
                    [](const auto &field) { return internal_storage_type(field.type); }) ||
                !exclusive_scan_shuffle(*scan, target->second, source_schema, stages, *join_stage)) continue;
        } else if (scan->id != *join_stage || join_tasks != tasks) continue;
        std::set<uint32_t> emitted_fields;
        for (size_t key_index = 0; key_index < probe_keys.size(); ++key_index) {
            auto probe_key = probe_output.at(probe_keys[key_index]);
            if (grouped) probe_key = scan_key(source_input, probe_key);
            if (!probe_key) continue;
            const auto column = std::find_if(source_output.begin(), source_output.end(),
                [&](const auto &attr) { return attr->expr_id() == probe_key->expr_id(); });
            if (column == source_output.end()) continue;
            const auto &key = source_schema.at(source->output_to_source_column().at(column - source_output.begin()));
            if (key.type.kind != StorageTypeId::BigInt && key.type.kind != StorageTypeId::Integer) continue;
            const auto build_column = build_output.layout->business_to_storage().at(build_keys[key_index]);
            if (build_column >= schema.size() || schema[build_column].type != key.type ||
                !emitted_fields.insert(key.id).second) continue;
            if (shuffle) {
                row_filters.push_back({producer->id, build_port, build_column, scan->id, target->second,
                    source->output_to_source_column().at(column - source_output.begin()), broadcast->exchange});
                break; // One necessary equality is sufficient for a safe prefilter.
            }
            result.push_back({*source->input()->definition().snapshot, key.id, producer->id, build_port,
                build_column, target->first, target->second, broadcast->exchange});
        }
        if (!shuffle && !emitted_fields.empty()) ++eligible_scans;
    }
    return result;
}
} // namespace
NativeRDDExecution NativeRDDGraphCompiler::assemble(const e::PlanningRDD::Ptr &wrapped,
        const std::shared_ptr<e::SQLExecutionRDD> &sql,
        p::PlanIdentity identity, p::SessionId session,
        execution::PlanningDispatcher &planning_owner, NativeJobCaptures *action_captures,
        ObserverBuilder &build_observer, InputAnalysis &inputs, ComputationDescription &descriptions, NativeJobStageIds *stage_ids, RangeCompilationReuse *range_reuse,
        bool result_metadata) {
    const auto &root = inputs.root;
    auto &read_policy = inputs.read_policy;
    const auto &requested_reads = inputs.requested_reads;
    auto &graph = descriptions.graph;
    auto &encodings = descriptions.encodings;
    auto &outputs = descriptions.outputs;
    auto &job_shuffles = descriptions.job_shuffles;
    auto &job_broadcasts = descriptions.job_broadcasts;
    auto &shuffle_origins = descriptions.shuffle_origins;
    auto &coalescible_exchanges = descriptions.coalescible_exchanges;
    auto &actual_shuffle_bindings = descriptions.actual_shuffle_bindings;
    p::ResultContract result;result.root=outputs.back().ref;
    const auto &result_layout=*outputs.back().layout;
    const auto result_attributes = result_layout.business_attributes();
    require(!result_attributes.empty() && !result_layout.row_carrier_ordinal(),
        "native RDD EP does not publish a private row-domain carrier");
    for(size_t i=0;i<result_layout.business_to_storage().size();++i) {
        const auto slot=result_layout.business_to_storage()[i];
        result.columns.push_back(outputs.back().output.columns.at(slot));
        result.columns.back().name=result_attributes.at(i)->name();
        result.bindings.push_back({slot,uint32_t(i),result.columns.back().value});
    }
    graph.result=result;
    // A zero-partition narrow chain has no execution to fuse. Keep its compiled
    // schema/cutoff facts, but only real Exchange writers and the result own
    // schedulable Stage records. Never remove a zero-map Exchange dependency.
    std::set<uint32_t> referenced_computations;
    for (const auto &consumer:graph.computations) for (const auto &part:consumer.partitions)
        for (const auto &input:part.inputs) if(input.producer) referenced_computations.insert(input.producer->stage_id);
    graph.computations.erase(std::remove_if(graph.computations.begin(),graph.computations.end(),[&](const auto &record) {
        if (!record.partitions.empty() || !record.exchanges.empty() || record.id==graph.execution.result_stage) return false;
        require(!referenced_computations.count(record.id), "a zero narrow domain cannot supply a real producer Task");
        return true;
    }),graph.computations.end());
    const auto global_rank_materializations=std::count_if(graph.computations.begin(),graph.computations.end(),
        [&](const auto &record) {
            return record.request.kind==p::PhysicalNodeKind::GlobalRank && record.exchanges.empty() &&
                record.id!=graph.execution.result_stage;
        });
    // Each actual Shuffle still has one writer, but multiple writers can
    // be ports of the same execution region. Count the independent result
    // and rank cuts separately; never trade a missing Exchange for a cut.
    std::set<uint32_t> expected_exchanges;
    for (const auto &capture : job_shuffles) expected_exchanges.insert(capture.exchange);
    for (const auto &capture : job_broadcasts) expected_exchanges.insert(capture.exchange);
    require(expected_exchanges.size() == job_shuffles.size() + job_broadcasts.size(),
        "duplicate native DAG Exchange identity");
    std::map<p::NodeId,uint32_t> computation_ids;
    for (const auto &computation : graph.computations) computation_ids.emplace(computation.request.node.id,computation.id);
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> native_input_ports;
    const bool capture_ports = !requested_reads.empty() || !graph.execution.snapshots.empty() || !job_broadcasts.empty();
    if (range_reuse && range_reuse->source_replan() && job_shuffles.empty()) range_reuse = nullptr;
    if (stage_ids && range_reuse && range_reuse->prepares_exchange()) {
        for (const auto &record : graph.computations) {
            // A prepared broadcast is first lowered as a Result. Its actual
            // Exchange is attached by the preparation owner after lowering.
            if ((!result_metadata && record.id == graph.execution.result_stage) ||
                    (record.exchanges.size() == 1 && (record.exchanges.front().kind == ExchangeKind::Hash ||
                        record.exchanges.front().kind == ExchangeKind::Broadcast)))
                graph.prepared_exchange_roots.insert(record.id);
        }
    }
    const auto reuse_hits = range_reuse ? range_reuse->hits() : 0;
    std::optional<NativeRDDCompiledRegion> prepared_inputless;
    bool ambiguous_inputless = false;
    auto lowered=lemo::diagnose_compilation("ep.regions",__FILE__,__LINE__,[]{return "compile and validate execution regions";},[&] {
    StartupTrace timing("master", "spark_read.lower_regions");
    return pc::lower_execution_regions(std::move(graph),{identity,session,{},{}},
        [&](const p::FragmentRequest &selected) {
            const auto found=encodings.find(selected.node.id);
            require(found!=encodings.end(),"native encoder received unknown selected computation");
            auto encoded=encode_selected_region(selected,found->second,identity,session,range_reuse);
            const auto &encoding = found->second;
            // Direct computation records identify the Result by its exact
            // graph root; they do not set FragmentRequest::public_result.
            if (selected.node.id == result.root.node && encoding.root == root && selected.inputs.empty() &&
                (!encoding.selection || encoding.selection->inputs.empty()) &&
                encoding.ordered_body == OrderedBodyEncoding::None && encoding.keyed == KeyedEncoding::None &&
                encoding.expand == ExpandEncoding::None && !encoding.full_outer_stage && !selected.union_phase &&
                encoding.kind != p::PhysicalNodeKind::GlobalRank &&
                encoded.checked && encoded.ports.empty() && encoded.checked->fragment().sources.empty()) {
                if (prepared_inputless || ambiguous_inputless) {
                    prepared_inputless.reset(); ambiguous_inputless = true;
                } else prepared_inputless = NativeRDDCompiledRegion{encoded.checked, 0, {}, encoding.layout};
            }
            if (capture_ports) for (const auto &port : encoded.ports)
                native_input_ports.emplace(std::make_pair(computation_ids.at(selected.node.id),port.physical_port),port.native_port);
            return encoded;
        });
    });
    if (range_reuse && range_reuse->hits() != reuse_hits) {
        log_planning_decision("native_read", range_reuse->source_replan() ?
            "source_replan_compilation_reuse" : range_reuse->prepares_exchange() ?
            "prepared_exchange_compilation_reuse" : "range_compilation_reuse", [&](LogRecord &record) {
            record.field("reused_computations", uint64_t(range_reuse->hits() - reuse_hits));
        });
    }
    size_t cuts = 0;
    for (const auto &stage : lowered.execution.stages) {
        if (stage.exchanges.empty()) ++cuts;
        for (const auto &exchange : stage.exchanges)
            require(expected_exchanges.erase(exchange.id) == 1, "native DAG acquired an unexpected Shuffle boundary");
    }
    require(expected_exchanges.empty() && cuts == 1 + size_t(global_rank_materializations),
        "native DAG lost a Shuffle or changed a non-Exchange boundary");
    c::PlanSchema public_schema; std::vector<c::ExprId> expr_ids;
    if (result_metadata) for (const auto &attribute : root->region()->output()) {
        public_schema.fields.push_back({attribute->name(),attribute->data_type(),attribute->nullable(),attribute->metadata(),attribute->type_annotations()});
        expr_ids.push_back(attribute->expr_id());
    }
    if (read_policy.enabled && read_policy.coalesce) for (auto &stage : lowered.execution.stages) {
        auto analysis = analyze_physical_shuffle_reads(lowered.execution, stage);
        if (analysis.groups.size() != 1) continue;
        const auto &group = analysis.groups.front();
        if (group.inputs.size() == 2 &&
                group.tasks.size() > 1 && group.tasks.size() == stage.tasks.size()) {
            auto input = root;
            auto access = e::CurrentAccess::get();
            const bool intermediate = stage.id != lowered.execution.result_stage;
            if (intermediate) {
                if (stage.table_output || !stage.native_variants.empty() || stage.exchanges.size() != 1 ||
                        stage.exchanges.front().kind != ExchangeKind::Hash) continue;
                const auto writer = actual_shuffle_bindings.find(stage.exchanges.front().id);
                if (writer == actual_shuffle_bindings.end() || !writer->second.reader) continue;
                input = writer->second.reader->parent();
                const auto region = checked_stage_computation(stage,0)->region();
                if (region ? !coalescible_join_region(*region) : !coalescible_join_fragment(*stage.native_fragment)) continue;
            }
            if (!coalescible_source_join(access,input->region(),intermediate)) continue;
            for (;;) {
                if (const auto aggregate = access.cast<const NativeAggregatePlanningRDD>(input)) input = aggregate->parent();
                else if (const auto narrow = access.cast<const NativeNarrowPlanningRDD>(input)) {
                    if (!::lemo::is_native_projection(narrow->region()) && !access.cast<const e::FilterExec>(narrow->region())) break;
                    input = narrow->parent();
                } else break;
            }
            const auto join = access.cast<const NativeJoinPlanningRDD>(input);
            if (join && access.cast<const e::joins::ShuffledHashJoinExec>(join->region()) &&
                    !join->computed_input(false) && !join->computed_input(true)) {
                const auto left = join->left();
                const auto right = join->right();
                const auto matches = [&](const auto &reader) {
                    return reader && reader->hash_binding() &&
                        std::any_of(group.inputs.begin(),group.inputs.end(),[&](const auto &port) {
                            const auto binding = actual_shuffle_bindings.find(port.exchange);
                            return binding != actual_shuffle_bindings.end() && binding->second.reader == reader &&
                                binding->second.buckets == group.buckets && !binding->second.exchange->advisory_partition_size() &&
                                binding->second.exchange->shuffle_origin() == e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS;
                        });
                };
                if (matches(left) && matches(right)) {
                    // The source controller jointly authenticates both selected reads.
                    stage.shuffle_reads = std::move(analysis.groups);
                    read_policy.source_groups.emplace(stage.id, stage.shuffle_reads);
                }
            }
            continue;
        }
        if (group.inputs.size() != 1 || group.tasks.size() < 2) continue;
        const auto exchange = group.inputs.front().exchange;
        const auto origin = shuffle_origins.find(exchange);
        if (origin == shuffle_origins.end()) continue;
        using Origin = e::exchange::ShuffleOrigin;
        if (stage.id == lowered.execution.result_stage) {
            if (!coalescible_exchanges.count(exchange) || origin->second != Origin::ENSURE_REQUIREMENTS) continue;
            stage.shuffle_reads = std::move(analysis.groups);
            read_policy.groups.emplace(stage.id, stage.shuffle_reads);
            continue;
        }
        // Register the original reducer layout for the source controller.
        // The generic terminal policy keeps its existing Final/Hash scope.
        if ((origin->second != Origin::ENSURE_REQUIREMENTS && origin->second != Origin::REPARTITION_BY_COL) ||
                !stage.native_fragment || !stage.native_variants.empty() || stage.table_output ||
                stage.exchanges.size() != 1 || stage.exchanges.front().kind != ExchangeKind::Hash ||
                group.revision || group.tasks.size() != group.buckets || group.tasks.size() != stage.tasks.size()) continue;
        if (!std::all_of(stage.tasks.begin(), stage.tasks.end(), [](const PlanTask &task) {
                return task.input_ports.size() == 1 && task.input_ports.front().kind == PartitionReadKind::Shuffle;
            })) continue;
        const auto source = actual_shuffle_bindings.find(exchange);
        if (source == actual_shuffle_bindings.end() || source->second.exchange->advisory_partition_size()) continue;
        const auto &fragment = *stage.native_fragment;
        const auto scope = fragment.partitioning.scope;
        const auto region = checked_stage_computation(stage, 0)->region();
        if (scope == NativePartitionScope::RowLocal || scope == NativePartitionScope::PartialAggregate ||
                scope == NativePartitionScope::HashAggregate || (region &&
                    (coalescible_sort_final_region(*region) || coalescible_partial_region(*region) ||
                     coalescible_aggregate_region(*region)))) {
            stage.shuffle_reads = std::move(analysis.groups);
            read_policy.source_groups.emplace(stage.id, stage.shuffle_reads);
        }
    }
    if(stage_ids) {
        std::map<uint32_t,uint32_t> exchanges,stages;
        std::map<uint32_t,int32_t> shuffle_ids;
        std::map<uint32_t,int32_t> broadcast_ids;
        for(const auto &capture:job_shuffles) {
            const auto dependency=capture.shuffle?capture.shuffle->dependency():capture.cartesian_map->dependency();
            const auto shuffle=dependency->shuffle_id();
            exchanges.emplace(capture.exchange,stage_ids->exchange(shuffle));
            shuffle_ids.emplace(capture.exchange,shuffle);
        }
        for(const auto &capture:job_broadcasts) {
            exchanges.emplace(capture.exchange,stage_ids->broadcast_exchange(capture.build->id()));
            broadcast_ids.emplace(capture.exchange,capture.build->id());
        }
        std::shared_ptr<const ExecutionPlanValidation> verified;
        PlanValidationReuse reuse;
        const auto order=validate_plan_reusing(lowered.execution,lowered.validation,verified,reuse);
        std::map<uint32_t,PlanStage *> original_stages;
        for(auto &stage:lowered.execution.stages)original_stages.emplace(stage.id,&stage);
        for(auto id:order) {
            auto &stage=*original_stages.at(id);
            std::vector<int32_t> sources;
            std::vector<int32_t> broadcasts;
            for(auto &exchange:stage.exchanges) {
                const auto source=shuffle_ids.find(exchange.id);
                if(source!=shuffle_ids.end())sources.push_back(source->second);
                const auto broadcast=broadcast_ids.find(exchange.id);
                if(broadcast!=broadcast_ids.end())broadcasts.push_back(broadcast->second);
                exchange.id=exchanges.at(exchange.id);
            }
            for(auto &task:stage.tasks) {
                for(auto &input:task.inputs)if(input.producer)input.producer->stage_id=stages.at(input.producer->stage_id);
                for(auto &port:task.input_ports)if(port.exchange)port.exchange=exchanges.at(port.exchange);
            }
            for(auto &group:stage.shuffle_reads)for(auto &input:group.inputs)if(input.exchange)input.exchange=exchanges.at(input.exchange);
            std::sort(sources.begin(),sources.end());
            std::sort(broadcasts.begin(),broadcasts.end());
            const auto next=stage_ids->producer(sources,stage,broadcasts);stages.emplace(id,next);stage.id=next;
        }
        lowered.execution.result_stage=stages.at(lowered.execution.result_stage);
        for(auto &entry:lowered.outputs) {
            auto &output=entry.second;output.stage=stages.at(output.stage);
            if(output.exchange)output.exchange=exchanges.at(output.exchange);
            for(auto &partition:output.partitions)for(auto &producer:partition.second)producer.stage_id=stages.at(producer.stage_id);
        }
        for(auto &trace:lowered.traces)trace.stage=stages.at(trace.stage);
        for(auto &trace:lowered.input_origins)trace.stage=stages.at(trace.stage);
        for(auto &capture:job_shuffles)capture.exchange=exchanges.at(capture.exchange);
        for(auto &capture:job_broadcasts)capture.exchange=exchanges.at(capture.exchange);
        std::map<uint32_t,e::exchange::ShuffleOrigin> origins;
        for(const auto &entry:shuffle_origins)origins.emplace(exchanges.at(entry.first),entry.second);
        shuffle_origins=std::move(origins);
        std::set<uint32_t> coalescible;
        for(auto id:coalescible_exchanges)coalescible.insert(exchanges.at(id));
        coalescible_exchanges=std::move(coalescible);
        std::map<uint32_t,NativeShuffleQueryStageBinding> bindings;
        for(auto &entry:actual_shuffle_bindings) {
            entry.second.exchange_id=exchanges.at(entry.first);
            bindings.emplace(entry.second.exchange_id,std::move(entry.second));
        }
        actual_shuffle_bindings=std::move(bindings);
        for(auto &entry:descriptions.read_computations)entry.second.exchange=exchanges.at(entry.second.exchange);
        const auto remap_read_policy = [&](auto &groups) {
            decltype(read_policy.groups) remapped;
            for (auto &entry : groups) {
                for (auto &group : entry.second) for (auto &input : group.inputs)
                    if (input.exchange) input.exchange = exchanges.at(input.exchange);
                remapped.emplace(stages.at(entry.first), std::move(entry.second));
            }
            groups = std::move(remapped);
        };
        remap_read_policy(read_policy.groups);
        remap_read_policy(read_policy.source_groups);
        // The remapped definition is revalidated below, before any witness or
        // observer is issued; source dependency identity alone never grants reuse.
    }
    // Resolve the producer from the final lowered EP, rather than assuming its
    // Stage id equals a pre-lowering computation id. Retain PP metadata only
    // for domains actually attached to this query's native coalescing policy.
    std::vector<NativeShuffleQueryStageBinding> observer_bindings;
    std::set<uint32_t> observed_exchanges;
    for(const auto &domain:read_policy.groups)for(const auto &group:domain.second)for(const auto &input:group.inputs) {
        if(!observed_exchanges.insert(input.exchange).second)continue;
        const auto found=actual_shuffle_bindings.find(input.exchange);
        require(found!=actual_shuffle_bindings.end(),"native AQE read domain lost its actual Exchange");
        auto binding=found->second;size_t owners=0;
        for(const auto &producer:lowered.execution.stages)for(const auto &exchange:producer.exchanges)
            if(exchange.id==input.exchange) {
                require(exchange.kind==ExchangeKind::Hash && exchange.buckets==binding.buckets,
                    "native AQE actual Exchange differs from lowered EP");
                binding.producer_stage=producer.id;binding.output_port=exchange.port;++owners;
            }
        require(owners==1,"native AQE actual Exchange has ambiguous EP ownership");
        observer_bindings.push_back(std::move(binding));
    }
    std::vector<NativeBroadcastPartitionPruning> partition_pruning;
    std::vector<NativeBroadcastRowFilter> row_filters;
    if (result_metadata)
        partition_pruning = broadcast_scan_candidates(inputs, descriptions, computation_ids, native_input_ports, lowered, row_filters);
    CompiledQuery query(std::move(lowered.execution));
    // Changed read-domain declarations invalidate the old stage fingerprint.
    // Reuse only matching immutable evidence; changed stages revalidate here.
    PlanValidationReuse validation_reuse;
    lemo::diagnose_compilation("ep.validation",__FILE__,__LINE__,[]{return "validate published execution plan";},[&] {
        validate_plan_reusing(query,lowered.validation,query.validation,validation_reuse);
    });
    read_policy.definition=query.validation;
    std::shared_ptr<AdaptivePhysicalPlan> adaptive;
    if (result_metadata) {
        adaptive=std::make_shared<AdaptivePhysicalPlan>();
        adaptive->shuffle_read_policy=std::move(read_policy);
    }
    std::vector<NativeResultPlanBinding::ShuffleBinding> source_bindings;
    // Source binding provenance is necessary even when optional coalescing is
    // disabled; it must not depend on the legacy decision policy's switch.
    for (const auto &entry : actual_shuffle_bindings) {
        auto b = entry.second; size_t owners = 0;
        for (const auto &producer : query.stages) for (const auto &edge : producer.exchanges)
            if (edge.id == b.exchange_id) {
                const auto kind=b.reader->hash_binding() ? ExchangeKind::Hash : ExchangeKind::RoundRobin;
                require(edge.kind == kind && edge.buckets == b.buckets,
                    "source Shuffle binding differs from its actual lowered EP");
                b.producer_stage = producer.id; b.output_port = edge.port; ++owners;
            }
        require(owners == 1,"source Hash binding has ambiguous native ownership");
        if (result_metadata) source_bindings.push_back({e::CurrentAccess::get().identity_key(b.reader),e::CurrentAccess::get().identity_key(b.exchange),
            b.shuffle_id,b.exchange_id,b.producer_stage,b.output_port,b.buckets});
    }
    if(result_metadata && !observer_bindings.empty())adaptive->materialization_observer=
        build_observer(std::move(observer_bindings), planning_owner);
    lemo::diagnose_compilation("ep.shuffle.policy",__FILE__,__LINE__,[]{return "validate Shuffle read policy";},[&] {
        validate_adaptive_shuffle_read_policy(query,result_metadata ? *adaptive->shuffle_read_policy : read_policy);
    });
    query.adaptive=std::move(adaptive);
    // Preserve the existing rejection/compilation order before publishing any
    // native execution attachment; direct computation is sealed only on success.
    const auto sealed = [&] {
        StartupTrace timing("master", "spark_read.seal_direct_compute");
        if (prepared_inputless) {
            auto scope = sql->captured_execution_conf_scope();
            root->seal_for_execution(&*prepared_inputless);
            return sql;
        }
        return e::export_execution_rdd(wrapped);
    }();
    require(sealed == sql, "native RDD export changed the actual SQLExecutionRDD core");
    query.native_job=lemo::diagnose_compilation("ep.job.capture",__FILE__,__LINE__,[]{return "bind native Job Shuffle producers";},[&] {
        return capture_native_job_compilation(sql,query,job_shuffles,job_broadcasts);
    });
    if (!result_metadata)
        return {{std::move(query), std::move(result), c::PlanSchema{}, {}, {}}, {}};
    auto result_binding = NativeResultPlanBinding(e::CurrentAccess::get().identity_key(wrapped->region()), query.validation);
    result_binding.shuffles_ = std::move(source_bindings);
    for (const auto &capture : job_broadcasts) {
        size_t owners = 0;
        for (const auto &stage : query.stages) for (const auto &exchange : stage.exchanges) {
            if (exchange.id != capture.exchange) continue;
            require(exchange.kind == ExchangeKind::Broadcast && exchange.buckets == 1,
                "source Broadcast binding differs from its actual lowered EP");
            result_binding.broadcasts_.push_back({capture.build,{exchange.id,stage.id,exchange.port}});
            ++owners;
        }
        require(owners == 1,"source Broadcast binding has ambiguous native ownership");
    }
    if(action_captures)*action_captures={std::move(job_shuffles),std::move(job_broadcasts)};
    issue_read_bindings(result_binding,query,inputs,descriptions,native_input_ports,lowered);
    return {{std::move(query),std::move(result),std::move(public_schema),std::move(expr_ids),std::move(partition_pruning),std::move(row_filters)},std::move(result_binding)};
}

} // namespace lemo
